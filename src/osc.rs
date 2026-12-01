//! VRChat への OSC 送信。

use std::{
    io,
    net::{Ipv4Addr, UdpSocket},
};

use rosc::{OscMessage, OscPacket, OscType, encoder};

use crate::config::OscConfig;

/// 常に送信するパラメーター。0〜255 の Int で、0 は心拍数なしを表す。
const MAIN_PARAM: &str = "VRCOSC/Heartrate/Value";

pub struct OscSender(UdpSocket);

impl OscSender {
    pub fn new() -> io::Result<Self> {
        UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).map(Self)
    }

    /// `bpm` が `None` のときは 0（心拍数なし）と未接続フラグだけを送る。
    /// 一部のポートで失敗しても残りには送信し、失敗内容を返す。
    pub fn send(&self, config: &OscConfig, bpm: Option<u16>) -> Result<(), String> {
        let packets = packets(config, bpm)?;
        let mut errors = Vec::new();
        for &port in &config.ports {
            for packet in &packets {
                if let Err(e) = self.0.send_to(packet, (Ipv4Addr::LOCALHOST, port)) {
                    errors.push(format!("ポート {port}: {e}"));
                    break;
                }
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join(" / "))
        }
    }
}

fn packets(config: &OscConfig, bpm: Option<u16>) -> Result<Vec<Vec<u8>>, String> {
    let extra = &config.extra_params;
    // VRChat の int パラメーターは 0〜255。
    let value = bpm.unwrap_or(0).min(255);
    let mut params = vec![(MAIN_PARAM, OscType::Int(value.into()))];
    if bpm.is_some() {
        let ratio = f32::from(value) / 255.0;
        params.push((&extra.int, OscType::Int(value.into())));
        params.push((&extra.percent, OscType::Float(ratio)));
        params.push((&extra.full_percent, OscType::Float(ratio * 2.0 - 1.0)));
    }
    params.push((&extra.connected, OscType::Bool(bpm.is_some())));

    params
        .into_iter()
        .map(|(name, value)| (name.trim(), value))
        .filter(|(name, _)| !name.is_empty())
        .map(|(name, value)| {
            encoder::encode(&OscPacket::Message(OscMessage {
                addr: format!("/avatar/parameters/{name}"),
                args: vec![value],
            }))
            .map_err(|e| format!("OSC のエンコードに失敗しました: {e}"))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ExtraParams;
    use std::time::Duration;

    fn receive(socket: &UdpSocket) -> (String, OscType) {
        let mut buf = [0; 1024];
        let n = socket.recv(&mut buf).unwrap();
        match rosc::decoder::decode_udp(&buf[..n]).unwrap().1 {
            OscPacket::Message(mut m) => (m.addr, m.args.remove(0)),
            OscPacket::Bundle(_) => panic!("unexpected bundle"),
        }
    }

    fn listener() -> UdpSocket {
        let s = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        s
    }

    #[test]
    fn sends_to_every_port_even_if_one_is_closed() {
        let (a, closed, b) = (listener(), listener(), listener());
        let config = OscConfig {
            ports: [&a, &closed, &b]
                .map(|s| s.local_addr().unwrap().port())
                .to_vec(),
            ..Default::default()
        };
        drop(closed);
        let sender = OscSender::new().unwrap();
        let address = "/avatar/parameters/VRCOSC/Heartrate/Value";
        for (bpm, want) in [(Some(85), 85), (Some(300), 255), (None, 0)] {
            sender.send(&config, bpm).unwrap();
            for s in [&a, &b] {
                assert_eq!(receive(s), (address.into(), OscType::Int(want)));
            }
        }
    }

    fn sent(config: &OscConfig, bpm: Option<u16>) -> Vec<(String, OscType)> {
        packets(config, bpm)
            .unwrap()
            .iter()
            .map(|p| match rosc::decoder::decode_udp(p).unwrap().1 {
                OscPacket::Message(mut m) => (m.addr, m.args.remove(0)),
                OscPacket::Bundle(_) => panic!("unexpected bundle"),
            })
            .collect()
    }

    #[test]
    fn extra_params_are_off_by_default_and_sent_when_named() {
        let mut config = OscConfig::default();
        assert_eq!(sent(&config, Some(85)).len(), 1);
        assert_eq!(sent(&config, None).len(), 1);

        config.extra_params = ExtraParams {
            int: "HR".into(),
            percent: " ".into(),
            full_percent: " Full ".into(),
            connected: "On".into(),
        };
        let p = |name: &str| format!("/avatar/parameters/{name}");
        assert_eq!(
            sent(&config, Some(255)),
            [
                (p(MAIN_PARAM), OscType::Int(255)),
                (p("HR"), OscType::Int(255)),
                (p("Full"), OscType::Float(1.0)),
                (p("On"), OscType::Bool(true)),
            ]
        );
        assert_eq!(
            sent(&config, None),
            [
                (p(MAIN_PARAM), OscType::Int(0)),
                (p("On"), OscType::Bool(false)),
            ]
        );
    }

    /// 旧版が保存した既定名 (HR など) を引き継がず、ポートは引き継ぐ。
    #[test]
    fn old_config_keeps_ports_but_not_param_names() {
        let config: OscConfig =
            serde_json::from_str(r#"{"ports":[9000,9010],"int_param":"HR"}"#).unwrap();
        assert_eq!(config.ports, [9000, 9010]);
        assert_eq!(config.extra_params, ExtraParams::default());
    }
}
