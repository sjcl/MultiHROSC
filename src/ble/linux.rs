//! Linux: BlueZ (bluetoothd) 経由の BLE 心拍計からの受信。BlueZ 公式の `bluer` を使う。

use std::{
    pin::Pin,
    time::{Duration, Instant},
};

use bluer::{Adapter, Address, Device, DeviceEvent, DeviceProperty, Session};
use futures_util::{Stream, StreamExt};
use tokio::{runtime::Runtime, time::timeout};

use super::{
    DEAD_AFTER, HEART_RATE_MEASUREMENT, HEART_RATE_SERVICE, POLL_INTERVAL, parse, runtime,
};
use crate::{
    config::BleDevice,
    source::{Error, HeartRateSource},
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// ペアリング済み、または心拍数サービスを持つと BlueZ が知っているデバイス。
pub fn devices() -> Result<Vec<BleDevice>, String> {
    let rt = runtime().map_err(|e| format!("{e:?}"))?;
    rt.block_on(async {
        let adapter = adapter().await.map_err(|e| match e {
            Error::Fatal(e) | Error::Retry(e) => e,
        })?;
        let mut devices = Vec::new();
        let addresses = adapter
            .device_addresses()
            .await
            .map_err(|e| format!("Bluetooth デバイスを取得できません: {e}"))?;
        for address in addresses {
            let Ok(device) = adapter.device(address) else {
                continue;
            };
            let paired = device.is_paired().await.unwrap_or(false);
            let heart_rate = device
                .uuids()
                .await
                .ok()
                .flatten()
                .is_some_and(|uuids| uuids.contains(&HEART_RATE_SERVICE));
            if !paired && !heart_rate {
                continue;
            }
            let name = device.alias().await.unwrap_or_else(|_| address.to_string());
            devices.push(BleDevice {
                id: address.to_string(),
                name,
            });
        }
        devices.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(devices)
    })
}

/// 既定のアダプター。bluetoothd が動いていない・アダプターが無いときはエラー。
async fn adapter() -> Result<Adapter, Error> {
    let session = Session::new().await.map_err(|e| {
        Error::Retry(format!(
            "Bluetooth サービス (bluetoothd) に接続できません: {e}"
        ))
    })?;
    let adapter = session
        .default_adapter()
        .await
        .map_err(|e| Error::Retry(format!("Bluetooth アダプターが見つかりません: {e}")))?;
    if !adapter.is_powered().await.unwrap_or(false) {
        return Err(Error::Retry("Bluetooth がオフになっています".into()));
    }
    Ok(adapter)
}

type BoxStream<T> = Pin<Box<dyn Stream<Item = T> + Send>>;

pub struct Client {
    device: Device,
    /// 自分で接続した場合だけ、終了時に切断する。
    connected_by_us: bool,
    notifications: Option<BoxStream<Vec<u8>>>,
    events: Option<BoxStream<DeviceEvent>>,
    last_received: Instant,
    /// 最後に drop する。D-Bus の接続とイベント処理を保持している。
    rt: Runtime,
}

impl Client {
    pub fn connect(id: &str) -> Result<Self, Error> {
        let address: Address = id
            .parse()
            .map_err(|_| Error::Fatal("心拍計のアドレスが不正です。選び直してください".into()))?;
        let rt = runtime()?;
        let (device, connected_by_us, setup) = rt.block_on(async {
            let adapter = adapter().await?;
            let device = adapter
                .device(address)
                .map_err(|e| Error::Retry(format!("デバイスを開けません: {e}")))?;
            let connected = device.is_connected().await.map_err(|_| {
                Error::Retry(
                    "心拍計が見つかりません。電源を入れ、ペアリングを確認してください".into(),
                )
            })?;
            let mut connected_by_us = false;
            if !connected {
                match timeout(CONNECT_TIMEOUT, device.connect()).await {
                    Ok(Ok(())) => connected_by_us = true,
                    Ok(Err(e)) => {
                        return Err(Error::Retry(format!(
                            "心拍計に接続できません。電源と距離を確認してください: {e}"
                        )));
                    }
                    Err(_) => {
                        return Err(Error::Retry(
                            "心拍計に接続できません。電源と距離を確認してください".into(),
                        ));
                    }
                }
            }
            // 失敗しても切断できるよう、デバイスは返す。
            let setup = subscribe(&device).await;
            Ok((device, connected_by_us, setup))
        })?;

        let mut client = Self {
            device,
            connected_by_us,
            notifications: None,
            events: None,
            last_received: Instant::now(),
            rt,
        };
        // ここで失敗しても、Drop で切断する。
        let (events, notifications) = setup?;
        client.events = Some(events);
        client.notifications = Some(notifications);
        Ok(client)
    }
}

/// 心拍数の通知を購読する。接続状態の変化も同時に受け取る。
async fn subscribe(device: &Device) -> Result<(BoxStream<DeviceEvent>, BoxStream<Vec<u8>>), Error> {
    let retry = |what: &'static str| move |e: bluer::Error| Error::Retry(format!("{what}: {e}"));

    let services = timeout(CONNECT_TIMEOUT, device.services())
        .await
        .map_err(|_| Error::Retry("心拍計のサービスを取得できません".into()))?
        .map_err(retry("心拍計のサービスを取得できません"))?;
    let mut service = None;
    for s in services {
        if s.uuid().await.ok() == Some(HEART_RATE_SERVICE) {
            service = Some(s);
            break;
        }
    }
    let service = service
        .ok_or_else(|| Error::Fatal("このデバイスは心拍数サービスに対応していません".into()))?;

    let mut characteristic = None;
    for c in service
        .characteristics()
        .await
        .map_err(retry("心拍計に接続できません"))?
    {
        if c.uuid().await.ok() == Some(HEART_RATE_MEASUREMENT) {
            characteristic = Some(c);
            break;
        }
    }
    let characteristic = characteristic
        .ok_or_else(|| Error::Fatal("心拍数の測定値を取得できないデバイスです".into()))?;

    let events = device
        .events()
        .await
        .map_err(retry("通知を登録できません"))?;
    let notifications = characteristic
        .notify()
        .await
        .map_err(retry("通知を有効にできません"))?;
    Ok((Box::pin(events), Box::pin(notifications)))
}

impl HeartRateSource for Client {
    fn poll(&mut self) -> Result<Option<u16>, Error> {
        let (Some(notifications), Some(events)) = (&mut self.notifications, &mut self.events)
        else {
            return Err(Error::Retry("心拍計との接続が切れました".into()));
        };
        let received = self.rt.block_on(async {
            let deadline = tokio::time::sleep(POLL_INTERVAL);
            tokio::pin!(deadline);
            loop {
                tokio::select! {
                    data = notifications.next() => {
                        return match data {
                            Some(data) => Ok(Some(parse(&data))),
                            None => Err(()),
                        };
                    }
                    event = events.next() => match event {
                        Some(DeviceEvent::PropertyChanged(DeviceProperty::Connected(false)))
                        | None => return Err(()),
                        Some(_) => {}
                    },
                    () = &mut deadline => return Ok(None),
                }
            }
        });
        match received {
            Ok(Some(bpm)) => {
                self.last_received = Instant::now();
                Ok(bpm)
            }
            Ok(None) if self.last_received.elapsed() >= DEAD_AFTER => {
                Err(Error::Retry("心拍計からのデータが途絶えました".into()))
            }
            Ok(None) => Ok(None),
            Err(()) => Err(Error::Retry("心拍計との接続が切れました".into())),
        }
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        // 通知のストリームを drop すると BlueZ に購読の停止を伝える。
        self.notifications = None;
        self.events = None;
        if self.connected_by_us {
            let device = &self.device;
            self.rt.block_on(async {
                if device.is_connected().await.unwrap_or(false) {
                    let _ = timeout(DISCONNECT_TIMEOUT, device.disconnect()).await;
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 実機の一覧取得。
    #[test]
    #[ignore = "Bluetooth が必要"]
    fn list_devices() {
        for device in devices().unwrap() {
            println!("{} {}", device.name, device.id);
        }
    }

    /// 1 台目のデバイスに接続し、受信内容かエラーを表示する。
    #[test]
    #[ignore = "BLE 心拍計が必要"]
    fn connect_first_device() {
        let device = devices().unwrap().remove(0);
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
