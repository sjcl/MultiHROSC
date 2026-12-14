//! macOS: CoreBluetooth 経由の BLE 心拍計からの受信。CoreBluetooth のラッパーとして `btleplug` を使う。
//!
//! macOS には BLE デバイスのペアリング一覧が無く、デバイスはアドレスではなく
//! Mac ごとの UUID で識別される。一覧は「他のアプリで接続中」と「検索で見つかった」心拍計を合わせたもの。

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
    platform::{Adapter, Manager, Peripheral, PeripheralId},
};
use futures_util::{Stream, StreamExt};
use tokio::{runtime::Runtime, time::timeout};
use uuid::Uuid;

use super::{
    DEAD_AFTER, HEART_RATE_MEASUREMENT, HEART_RATE_SERVICE, POLL_INTERVAL, parse, runtime,
};
use crate::{
    config::BleDevice,
    source::{Error, HeartRateSource},
};

/// 一覧取得時の検索時間。心拍計は通常 1 秒以内に見つかる。
const SCAN_TIME: Duration = Duration::from_secs(4);
/// 接続時、他のアプリで接続中でなく CoreBluetooth が覚えてもいないときに探す時間。
const FIND_TIMEOUT: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// 起動直後の CoreBluetooth は状態が Unknown なので、少し待つ。
const POWER_TIMEOUT: Duration = Duration::from_secs(3);

/// 他のアプリで接続中の心拍計と、検索で見つかった心拍計。
pub fn devices() -> Result<Vec<BleDevice>, String> {
    let rt = runtime().map_err(|e| format!("{e:?}"))?;
    rt.block_on(async {
        let adapter = adapter().await.map_err(|e| match e {
            Error::Fatal(e) | Error::Retry(e) => e,
        })?;
        let error = |e: btleplug::Error| format!("心拍計を検索できません: {e}");
        let mut found = BTreeMap::new();
        let connected = adapter
            .retrieve_peripherals(RetrievePeripheralsOptions {
                identifiers: None,
                services: Some(vec![HEART_RATE_SERVICE]),
            })
            .await
            .map_err(error)?;
        for peripheral in connected {
            found.insert(peripheral.id(), peripheral);
        }

        adapter
            .start_scan(ScanFilter {
                services: vec![HEART_RATE_SERVICE],
            })
            .await
            .map_err(error)?;
        tokio::time::sleep(SCAN_TIME).await;
        let _ = adapter.stop_scan().await;
        for peripheral in adapter.peripherals().await.map_err(error)? {
            found.entry(peripheral.id()).or_insert(peripheral);
        }

        let mut devices = Vec::new();
        for (id, peripheral) in found {
            let id = uuid_of(&id);
            let properties = peripheral.properties().await.ok().flatten();
            let name = properties
                .and_then(|p| p.local_name.or(p.advertisement_name))
                .unwrap_or_else(|| format!("名前なし ({})", &id.to_string()[..8]));
            devices.push(BleDevice {
                id: id.to_string(),
                name,
            });
        }
        devices.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(devices)
    })
}

fn uuid_of(id: &PeripheralId) -> Uuid {
    // macOS の PeripheralId は UUID の表示形式で文字列化される。
    id.to_string().parse().unwrap_or_default()
}

async fn adapter() -> Result<Adapter, Error> {
    let unavailable = |e: btleplug::Error| Error::Retry(format!("Bluetooth を使用できません: {e}"));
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
            _ => {
                return Err(Error::Retry(
                    "Bluetooth がオフか、このアプリに使用が許可されていません。\
                     システム設定の「プライバシーとセキュリティ」→「Bluetooth」を確認してください"
                        .into(),
                ));
            }
        }
    }
}

type BoxStream<T> = Pin<Box<dyn Stream<Item = T> + Send>>;

pub struct Client {
    peripheral: Peripheral,
    characteristic: Option<Characteristic>,
    notifications: Option<BoxStream<ValueNotification>>,
    events: Option<BoxStream<CentralEvent>>,
    last_received: Instant,
    /// 最後に drop する。CoreBluetooth との連絡を保持している。
    _adapter: Adapter,
    rt: Runtime,
}

impl Client {
    pub fn connect(id: &str) -> Result<Self, Error> {
        let uuid: Uuid = id
            .parse()
            .map_err(|_| Error::Fatal("心拍計の ID が不正です。選び直してください".into()))?;
        let id = PeripheralId::from(uuid);
        let rt = runtime()?;
        let (adapter, peripheral, events) = rt.block_on(async {
            let adapter = adapter().await?;
            // 切断を取りこぼさないよう、接続前に購読しておく。
            let events = adapter
                .events()
                .await
                .map_err(|e| Error::Retry(format!("通知を登録できません: {e}")))?;
            let peripheral = find(&adapter, &id).await?;
            match timeout(CONNECT_TIMEOUT, peripheral.connect()).await {
                Ok(Ok(())) => Ok((adapter, peripheral, events)),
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

/// 他のアプリで接続中か、CoreBluetooth が覚えているデバイスを取り出す。無ければ検索する。
async fn find(adapter: &Adapter, id: &PeripheralId) -> Result<Peripheral, Error> {
    let not_found = || Error::Retry("心拍計が見つかりません。電源を入れて装着してください".into());
    if let Ok(mut known) = adapter
        .retrieve_peripherals(RetrievePeripheralsOptions {
            identifiers: Some(vec![id.clone()]),
            services: None,
        })
        .await
        && let Some(peripheral) = known.pop()
    {
        return Ok(peripheral);
    }

    let mut events = adapter.events().await.map_err(|_| not_found())?;
    adapter
        .start_scan(ScanFilter {
            services: vec![HEART_RATE_SERVICE],
        })
        .await
        .map_err(|_| not_found())?;
    let found = timeout(FIND_TIMEOUT, async {
        if let Ok(peripheral) = adapter.peripheral(id).await {
            return Some(peripheral);
        }
        while let Some(event) = events.next().await {
            if let CentralEvent::DeviceDiscovered(found) | CentralEvent::DeviceUpdated(found) =
                event
                && found == *id
            {
                return adapter.peripheral(id).await.ok();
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
        self.rt.block_on(async {
            let _ = timeout(DISCONNECT_TIMEOUT, async {
                if let Some(c) = &characteristic {
                    let _ = peripheral.unsubscribe(c).await;
                }
                let _ = peripheral.disconnect().await;
            })
            .await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 実機での検索。Bluetooth の使用許可が必要。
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
