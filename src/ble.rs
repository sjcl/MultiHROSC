//! ペアリング済み BLE 心拍計 (Heart Rate Service) からの受信。Windows のみ対応。

use std::{
    sync::mpsc::{self, Receiver, RecvTimeoutError},
    time::{Duration, Instant},
};

use windows::{
    Devices::{
        Bluetooth::{
            BluetoothCacheMode, BluetoothConnectionStatus, BluetoothLEDevice,
            GenericAttributeProfile::{
                GattCharacteristic, GattCharacteristicUuids,
                GattClientCharacteristicConfigurationDescriptorValue as Cccd,
                GattCommunicationStatus, GattDeviceService, GattServiceUuids,
                GattValueChangedEventArgs,
            },
        },
        Enumeration::DeviceInformation,
    },
    Foundation::TypedEventHandler,
    Storage::Streams::DataReader,
    core::{HSTRING, IInspectable, Ref},
};

use crate::{
    config::BleDevice,
    source::{Error, HeartRateSource},
};

const POLL_INTERVAL: Duration = Duration::from_millis(200);
/// 接続が残ったまま通知が止まった場合も、繋ぎ直して復旧を試みる。
const DEAD_AFTER: Duration = Duration::from_secs(60);

/// Windows でペアリング済みの BLE デバイス。心拍計以外も含む。
pub fn paired_devices() -> Result<Vec<BleDevice>, String> {
    let find = || -> windows::core::Result<Vec<BleDevice>> {
        let selector = BluetoothLEDevice::GetDeviceSelectorFromPairingState(true)?;
        let mut devices = DeviceInformation::FindAllAsyncAqsFilter(&selector)?
            .join()?
            .into_iter()
            .map(|info| {
                Ok(BleDevice {
                    id: info.Id()?.to_string_lossy(),
                    name: info.Name()?.to_string_lossy(),
                })
            })
            .collect::<windows::core::Result<Vec<_>>>()?;
        devices.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(devices)
    };
    find().map_err(|e| format!("Bluetooth デバイスを取得できません: {}", e.message()))
}

enum Event {
    Measurement(Option<u16>),
    Disconnected,
}

pub struct Client {
    device: BluetoothLEDevice,
    service: GattDeviceService,
    characteristic: GattCharacteristic,
    value_token: i64,
    status_token: i64,
    events: Receiver<Event>,
    last_received: Instant,
}

impl Client {
    pub fn connect(id: &str) -> Result<Self, Error> {
        let retry = |what: &str| {
            let what = what.to_owned();
            move |e: windows::core::Error| Error::Retry(format!("{what}: {}", e.message()))
        };
        let unreachable =
            || Error::Retry("心拍計に接続できません。電源と距離を確認してください".into());

        let device = BluetoothLEDevice::FromIdAsync(&HSTRING::from(id))
            .and_then(|op| op.join())
            .map_err(retry("デバイスを開けません。ペアリングを確認してください"))?;

        let services = GattServiceUuids::HeartRate()
            .and_then(|uuid| {
                device.GetGattServicesForUuidWithCacheModeAsync(uuid, BluetoothCacheMode::Uncached)
            })
            .and_then(|op| op.join())
            .map_err(retry("心拍計に接続できません"))?;
        if services.Status() != Ok(GattCommunicationStatus::Success) {
            return Err(unreachable());
        }
        let service = services
            .Services()
            .ok()
            .and_then(|s| s.into_iter().next())
            .ok_or_else(|| Error::Fatal("このデバイスは心拍数サービスに対応していません".into()))?;

        let characteristics = GattCharacteristicUuids::HeartRateMeasurement()
            .and_then(|uuid| {
                service
                    .GetCharacteristicsForUuidWithCacheModeAsync(uuid, BluetoothCacheMode::Uncached)
            })
            .and_then(|op| op.join())
            .map_err(retry("心拍計に接続できません"))?;
        if characteristics.Status() != Ok(GattCommunicationStatus::Success) {
            return Err(unreachable());
        }
        let characteristic = characteristics
            .Characteristics()
            .ok()
            .and_then(|c| c.into_iter().next())
            .ok_or_else(|| Error::Fatal("心拍数の測定値を取得できないデバイスです".into()))?;

        let (tx, events) = mpsc::channel();
        let value_tx = tx.clone();
        let value_token = characteristic
            .ValueChanged(&TypedEventHandler::new(
                move |_, args: Ref<GattValueChangedEventArgs>| {
                    let buffer = args.ok()?.CharacteristicValue()?;
                    let reader = DataReader::FromBuffer(&buffer)?;
                    let mut data = vec![0; reader.UnconsumedBufferLength()? as usize];
                    reader.ReadBytes(&mut data)?;
                    let _ = value_tx.send(Event::Measurement(parse(&data)));
                    Ok(())
                },
            ))
            .map_err(retry("通知を登録できません"))?;
        // ここから先で失敗しても、Drop でハンドラーを解除する。
        let mut client = Self {
            device,
            service,
            characteristic,
            value_token,
            status_token: 0,
            events,
            last_received: Instant::now(),
        };

        client.status_token = client
            .device
            .ConnectionStatusChanged(&TypedEventHandler::new(
                move |device: Ref<BluetoothLEDevice>, _: Ref<IInspectable>| {
                    if device.ok()?.ConnectionStatus()? == BluetoothConnectionStatus::Disconnected {
                        let _ = tx.send(Event::Disconnected);
                    }
                    Ok(())
                },
            ))
            .map_err(retry("通知を登録できません"))?;

        let written = client
            .characteristic
            .WriteClientCharacteristicConfigurationDescriptorWithResultAsync(Cccd::Notify)
            .and_then(|op| op.join())
            .and_then(|result| result.Status())
            .map_err(retry("通知を有効にできません"))?;
        if written != GattCommunicationStatus::Success {
            return Err(unreachable());
        }
        client.last_received = Instant::now();
        Ok(client)
    }
}

impl HeartRateSource for Client {
    fn poll(&mut self) -> Result<Option<u16>, Error> {
        match self.events.recv_timeout(POLL_INTERVAL) {
            Ok(Event::Measurement(bpm)) => {
                self.last_received = Instant::now();
                Ok(bpm)
            }
            Ok(Event::Disconnected) | Err(RecvTimeoutError::Disconnected) => {
                Err(Error::Retry("心拍計との接続が切れました".into()))
            }
            Err(RecvTimeoutError::Timeout) if self.last_received.elapsed() >= DEAD_AFTER => {
                Err(Error::Retry("心拍計からのデータが途絶えました".into()))
            }
            Err(RecvTimeoutError::Timeout) => Ok(None),
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        // 接続中なら通知を止めてから閉じる。切断済みの相手への書き込みで待たされないようにする。
        if self.device.ConnectionStatus() == Ok(BluetoothConnectionStatus::Connected) {
            let _ = self
                .characteristic
                .WriteClientCharacteristicConfigurationDescriptorWithResultAsync(Cccd::None)
                .and_then(|op| op.join());
        }
        let _ = self.characteristic.RemoveValueChanged(self.value_token);
        if self.status_token != 0 {
            let _ = self.device.RemoveConnectionStatusChanged(self.status_token);
        }
        // サービスとデバイスを閉じないと、Windows が接続を保持し続ける。
        let _ = self.service.Close();
        let _ = self.device.Close();
    }
}

/// Heart Rate Measurement (0x2A37) を解析する。
/// 皮膚との接触を検出できる機器で、接触していないときは `None` を返す。
fn parse(data: &[u8]) -> Option<u16> {
    let flags = *data.first()?;
    let bpm = if flags & 0b1 == 0 {
        u16::from(*data.get(1)?)
    } else {
        u16::from_le_bytes([*data.get(1)?, *data.get(2)?])
    };
    let contact_supported = flags & 0b100 != 0;
    let contact_detected = flags & 0b010 != 0;
    if contact_supported && !contact_detected {
        return None;
    }
    (bpm > 0).then_some(bpm)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_heart_rate_measurement() {
        assert_eq!(parse(&[0x00, 72]), Some(72));
        // 16 bit 値と、後続の RR 間隔などのフィールド。
        assert_eq!(parse(&[0x01, 0x2C, 0x01, 0xAA, 0xBB]), Some(300));
        // 接触検出に対応し、接触している / していない。
        assert_eq!(parse(&[0x06, 80]), Some(80));
        assert_eq!(parse(&[0x04, 80]), None);
        assert_eq!(parse(&[0x00, 0]), None);
        assert_eq!(parse(&[0x01, 0x50]), None);
        assert_eq!(parse(&[]), None);
    }

    /// 実機の一覧取得。ペアリング済みデバイスを表示する。
    #[test]
    #[ignore = "Bluetooth が必要"]
    fn list_paired_devices() {
        for device in paired_devices().unwrap() {
            println!("{} {}", device.name, device.id);
        }
    }

    /// 1 台目のペアリング済みデバイスに接続し、受信内容かエラーを表示する。
    #[test]
    #[ignore = "ペアリング済みの BLE デバイスが必要"]
    fn connect_first_paired_device() {
        let device = paired_devices().unwrap().remove(0);
        match Client::connect(&device.id) {
            Ok(mut client) => {
                for _ in 0..25 {
                    println!("{:?}", client.poll().map_err(|e| format!("{e:?}")));
                }
            }
            Err(e) => println!("{}: {e:?}", device.name),
        }
    }
}
