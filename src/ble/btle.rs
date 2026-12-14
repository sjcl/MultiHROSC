//! Linux / macOS: `btleplug` 経由の BLE 心拍計からの受信。
//! Linux では BlueZ (bluetoothd)、macOS では CoreBluetooth を使う。
//!
//! 一覧は「BlueZ が知っている心拍計 (Linux。ペアリング済みを含む)」「他のアプリで接続中の心拍計」
//! 「検索で見つかった心拍計」を合わせたもの。macOS には BLE のペアリング一覧が無く、
//! デバイスはアドレスではなく Mac ごとの UUID で識別される。
//! 保存する ID は `PeripheralId` の文字列表現 (Linux は BlueZ のオブジェクトパス、macOS は UUID)。

use std::{
    collections::BTreeMap,
    pin::Pin,
    time::{Duration, Instant},
};

use btleplug::{
    api::{
        Central, CentralEvent, CentralState, Characteristic, Manager as _, Peripheral as _,
        RetrievePeripheralsOptions, ScanFilter, ValueNotification,
    },
    platform::{Adapter, Manager, Peripheral},
};
use futures_util::{Stream, StreamExt};
use tokio::{runtime::Runtime, time::timeout};

use super::{
    DEAD_AFTER, HEART_RATE_MEASUREMENT, HEART_RATE_SERVICE, POLL_INTERVAL, parse, runtime,
};
use crate::{
    config::BleDevice,
    source::{Error, HeartRateSource},
};

/// 一覧取得時の検索時間。心拍計は通常 1 秒以内に見つかる。
const SCAN_TIME: Duration = Duration::from_secs(4);
/// 接続時、見つかっていないデバイスを探す時間。
const FIND_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// 起動直後の CoreBluetooth は状態が Unknown なので、少し待つ。
const POWER_TIMEOUT: Duration = Duration::from_secs(3);

const UNAVAILABLE: &str = if cfg!(target_os = "macos") {
    "Bluetooth がオフか、このアプリに使用が許可されていません。\
     システム設定の「プライバシーとセキュリティ」→「Bluetooth」を確認してください"
} else {
    "Bluetooth がオフになっています"
};

const NO_SERVICE: &str = if cfg!(target_os = "macos") {
    "Bluetooth を使用できません"
} else {
    "Bluetooth サービス (bluetoothd) に接続できません"
};

pub fn devices() -> Result<Vec<BleDevice>, String> {
    let rt = runtime().map_err(message)?;
    rt.block_on(async {
        let adapter = adapter().await.map_err(message)?;
        let error = |e: btleplug::Error| format!("心拍計を検索できません: {e}");

        // 値は、心拍数サービスを持つと分かっているか。
        let mut found: BTreeMap<String, (Peripheral, bool)> = BTreeMap::new();
        let connected = adapter
            .retrieve_peripherals(RetrievePeripheralsOptions {
                identifiers: None,
                services: Some(vec![HEART_RATE_SERVICE]),
            })
            .await
            .unwrap_or_default();
        for peripheral in connected {
            found.insert(peripheral.id().to_string(), (peripheral, true));
        }

        adapter
            .start_scan(ScanFilter {
                services: vec![HEART_RATE_SERVICE],
            })
            .await
            .map_err(error)?;
        tokio::time::sleep(SCAN_TIME).await;
        let _ = adapter.stop_scan().await;
        // Linux では検索で見つかったものに加え、BlueZ が知っているすべてのデバイスが返る。
        for peripheral in adapter.peripherals().await.map_err(error)? {
            found
                .entry(peripheral.id().to_string())
                .or_insert((peripheral, false));
        }

        let mut devices = Vec::new();
        for (id, (peripheral, heart_rate)) in found {
            let properties = peripheral.properties().await.ok().flatten();
            let heart_rate = heart_rate
                || properties
                    .as_ref()
                    .is_some_and(|p| p.services.contains(&HEART_RATE_SERVICE));
            if !heart_rate {
                continue;
            }
            let name = properties
                .and_then(|p| p.local_name.or(p.advertisement_name))
                .unwrap_or_else(|| format!("名前なし ({id})"));
            devices.push(BleDevice { id, name });
        }
        devices.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(devices)
    })
}

fn message(e: Error) -> String {
    match e {
        Error::Fatal(e) | Error::Retry(e) => e,
    }
}

async fn adapter() -> Result<Adapter, Error> {
    let unavailable = |e: btleplug::Error| Error::Retry(format!("{NO_SERVICE}: {e}"));
    let manager = Manager::new().await.map_err(unavailable)?;
    let adapter = manager
        .adapters()
        .await
        .map_err(unavailable)?
        .into_iter()
        .next()
        .ok_or_else(|| Error::Retry("Bluetooth アダプターが見つかりません".into()))?;
    let start = Instant::now();
    loop {
        match adapter.adapter_state().await.map_err(unavailable)? {
            CentralState::PoweredOn => return Ok(adapter),
            _ if start.elapsed() < POWER_TIMEOUT => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            _ => return Err(Error::Retry(UNAVAILABLE.into())),
        }
    }
}

type BoxStream<T> = Pin<Box<dyn Stream<Item = T> + Send>>;

pub struct Client {
    peripheral: Peripheral,
    /// 自分で接続した場合だけ、終了時に切断する。
    connected_by_us: bool,
    characteristic: Option<Characteristic>,
    notifications: Option<BoxStream<ValueNotification>>,
    events: Option<BoxStream<CentralEvent>>,
    last_received: Instant,
    /// 最後に drop する。BlueZ / CoreBluetooth との連絡を保持している。
    _adapter: Adapter,
    rt: Runtime,
}

impl Client {
    pub fn connect(id: &str) -> Result<Self, Error> {
        let rt = runtime()?;
        let (adapter, peripheral, connected_by_us, events) = rt.block_on(async {
            let adapter = adapter().await?;
            // 切断を取りこぼさないよう、接続前に購読しておく。
            let events = adapter
                .events()
                .await
                .map_err(|e| Error::Retry(format!("通知を登録できません: {e}")))?;
            let peripheral = find(&adapter, id).await?;
            if peripheral.is_connected().await.unwrap_or(false) {
                return Ok((adapter, peripheral, false, events));
            }
            match timeout(CONNECT_TIMEOUT, peripheral.connect()).await {
                Ok(Ok(())) => Ok((adapter, peripheral, true, events)),
                _ => {
                    // CoreBluetooth の接続要求は自然には期限切れにならないため、取り消す。
                    let _ = timeout(DISCONNECT_TIMEOUT, peripheral.disconnect()).await;
                    Err(Error::Retry(
                        "心拍計に接続できません。電源と距離を確認してください".into(),
                    ))
                }
            }
        })?;

        let mut client = Self {
            peripheral,
            connected_by_us,
            characteristic: None,
            notifications: None,
            events: Some(events),
            last_received: Instant::now(),
            _adapter: adapter,
            rt,
        };
        // ここで失敗しても、Drop で切断する。
        let (characteristic, notifications) = client.rt.block_on(subscribe(&client.peripheral))?;
        client.characteristic = Some(characteristic);
        client.notifications = Some(notifications);
        client.last_received = Instant::now();
        Ok(client)
    }
}

/// 既知・接続中のデバイスから探し、無ければ検索する。
async fn find(adapter: &Adapter, id: &str) -> Result<Peripheral, Error> {
    let not_found = || Error::Retry("心拍計が見つかりません。電源を入れて装着してください".into());
    let matches = |p: &Peripheral| p.id().to_string() == id;

    // Linux では BlueZ が知っているデバイスすべて。macOS ではこのアプリで見つけたもの。
    if let Ok(known) = adapter.peripherals().await
        && let Some(p) = known.into_iter().find(matches)
    {
        return Ok(p);
    }
    // 他のアプリで接続中のもの。
    if let Ok(connected) = adapter
        .retrieve_peripherals(RetrievePeripheralsOptions {
            identifiers: None,
            services: Some(vec![HEART_RATE_SERVICE]),
        })
        .await
        && let Some(p) = connected.into_iter().find(matches)
    {
        return Ok(p);
    }
    // macOS: 以前見つけたデバイスは、検索しなくても UUID で取り出せる。
    #[cfg(target_os = "macos")]
    if let Ok(uuid) = id.parse::<uuid::Uuid>()
        && let Ok(known) = adapter
            .retrieve_peripherals(RetrievePeripheralsOptions {
                identifiers: Some(vec![btleplug::platform::PeripheralId::from(uuid)]),
                services: None,
            })
            .await
        && let Some(p) = known.into_iter().find(matches)
    {
        return Ok(p);
    }

    let mut events = adapter.events().await.map_err(|_| not_found())?;
    adapter
        .start_scan(ScanFilter {
            services: vec![HEART_RATE_SERVICE],
        })
        .await
        .map_err(|_| not_found())?;
    let found = timeout(FIND_TIMEOUT, async {
        while let Some(event) = events.next().await {
            if let CentralEvent::DeviceDiscovered(found) | CentralEvent::DeviceUpdated(found) =
                event
                && found.to_string() == id
            {
                return adapter.peripheral(&found).await.ok();
            }
        }
        None
    })
    .await;
    let _ = adapter.stop_scan().await;
    found.ok().flatten().ok_or_else(not_found)
}

async fn subscribe(
    peripheral: &Peripheral,
) -> Result<(Characteristic, BoxStream<ValueNotification>), Error> {
    let retry = |what: &'static str| move |e: btleplug::Error| Error::Retry(format!("{what}: {e}"));
    timeout(CONNECT_TIMEOUT, peripheral.discover_services())
        .await
        .map_err(|_| Error::Retry("心拍計のサービスを取得できません".into()))?
        .map_err(retry("心拍計のサービスを取得できません"))?;
    let service = peripheral
        .services()
        .into_iter()
        .find(|s| s.uuid == HEART_RATE_SERVICE)
        .ok_or_else(|| Error::Fatal("このデバイスは心拍数サービスに対応していません".into()))?;
    let characteristic = service
        .characteristics
        .into_iter()
        .find(|c| c.uuid == HEART_RATE_MEASUREMENT)
        .ok_or_else(|| Error::Fatal("心拍数の測定値を取得できないデバイスです".into()))?;
    let notifications = peripheral
        .notifications()
        .await
        .map_err(retry("通知を登録できません"))?;
    peripheral
        .subscribe(&characteristic)
        .await
        .map_err(retry("通知を有効にできません"))?;
    Ok((characteristic, notifications))
}

impl HeartRateSource for Client {
    fn poll(&mut self) -> Result<Option<u16>, Error> {
        let (Some(notifications), Some(events)) = (&mut self.notifications, &mut self.events)
        else {
            return Err(Error::Retry("心拍計との接続が切れました".into()));
        };
        let id = self.peripheral.id();
        let received = self.rt.block_on(async {
            let deadline = tokio::time::sleep(POLL_INTERVAL);
            tokio::pin!(deadline);
            loop {
                tokio::select! {
                    notification = notifications.next() => match notification {
                        Some(n) if n.uuid == HEART_RATE_MEASUREMENT => {
                            return Ok(Some(parse(&n.value)));
                        }
                        Some(_) => {}
                        None => return Err(()),
                    },
                    event = events.next() => match event {
                        Some(CentralEvent::DeviceDisconnected(gone)) if gone == id => {
                            return Err(());
                        }
                        Some(_) => {}
                        None => return Err(()),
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
        self.notifications = None;
        self.events = None;
        let peripheral = &self.peripheral;
        let characteristic = self.characteristic.take();
        let disconnect = self.connected_by_us;
        self.rt.block_on(async {
            let _ = timeout(DISCONNECT_TIMEOUT, async {
                if let Some(c) = &characteristic {
                    let _ = peripheral.unsubscribe(c).await;
                }
                if disconnect {
                    let _ = peripheral.disconnect().await;
                }
            })
            .await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 実機での検索。macOS では Bluetooth の使用許可が必要。
    #[test]
    #[ignore = "Bluetooth が必要"]
    fn list_devices() {
        for device in devices().unwrap() {
            println!("{} {}", device.name, device.id);
        }
    }

    /// 1 台目の心拍計に接続し、受信内容かエラーを表示する。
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
