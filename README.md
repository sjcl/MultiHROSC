# MultiHROSC

Pulsoid の WebSocket、または BLE 心拍計から心拍数を受信し、VRChat に OSC で送信するデスクトップアプリです。
複数のポートを登録でき、同じ PC で動く複数の VRChat クライアントに同時に送信できます。

## ダウンロード

[Releases](https://github.com/sjcl/MultiHROSC/releases) から OS に合ったファイルをダウンロードします。

| OS | ファイル |
| --- | --- |
| Windows (x64) | `MultiHROSC-<版>-windows-x64.zip` の `MultiHROSC.exe`（同じフォルダーの `openvr_api.dll` ごと展開） |
| macOS (Apple Silicon / Intel) | `MultiHROSC-<版>-macos-universal.zip` の `MultiHROSC.app` |
| Linux (x64) | `MultiHROSC-<版>-linux-x64.tar.gz` の `MultiHROSC`（`libdbus-1` と BlueZ が必要。`libopenvr_api.so` ごと展開） |

### macOS で初めて開くとき

開発者 ID で署名していないため、初回は「開発元を確認できない」などの警告が出て開けません。次のどちらかで開いてください。

- `MultiHROSC.app` を一度開いて警告を閉じたあと、システム設定の「プライバシーとセキュリティ」で「このまま開く」を押す。
- ターミナルで `xattr -dr com.apple.quarantine /path/to/MultiHROSC.app` を実行してから開く。

BLE 心拍計を使うには、初回に表示される Bluetooth の使用許可を許可してください。後から変える場合は、システム設定の「プライバシーとセキュリティ」→「Bluetooth」で設定します。
アプリを更新すると、許可を求められることがあります。

## ソースからのビルド

`cargo run --release` で起動します。Linux では `libdbus-1-dev` と `pkg-config`（Debian / Ubuntu の場合）が必要です。
macOS ではターミナルから起動した場合、Bluetooth の使用許可はターミナルのアプリに対して求められます。
`.app` は `packaging/macos/bundle.sh` で作れます。

## 使い方

1. アプリを起動します。
2. 心拍数の取得元を選びます。
   - Pulsoid: [Pulsoid](https://pulsoid.net/ui/keys) で `data:heart_rate:read` 権限のあるトークンを発行し、GUI に入力します（トークンの手動発行には Pulsoid の有料プランまたはトライアルが必要です）。
   - BLE 心拍計: 標準の Heart Rate Service に対応した機器が使えます。Windows / Linux / macOS に対応しています。
     - Windows: Windows の設定で心拍計をペアリングし、GUI の一覧から選びます。
     - Linux: BlueZ (`bluetoothd`) が必要です。心拍計を装着して「更新」を押すと、見つかった心拍計とペアリング済みの心拍計が一覧に出ます。
     - macOS: 心拍計を装着して「更新」を押し、見つかった心拍計を選びます。初回は Bluetooth の使用許可を求められます。
3. 送信先ポートを登録して「接続」を押します。
4. VRChat 側で OSC を有効にします。

2 つ目以降の VRChat は、起動オプションで受信ポートを変えてください。

```
--osc=9010:127.0.0.1:9011
```

この例では、アプリに `9010` を追加します。ポートは接続中でも変更できます。

## 送信するパラメーター

| アドレス | 型 | 値 |
| --- | --- | --- |
| `/avatar/parameters/VRCOSC/Heartrate/Value` | Int | 心拍数（1〜255）。0 は心拍数なし |

### 追加のパラメーター

次の値も、GUI の「追加のアバターパラメーター」で名前を入力すると `/avatar/parameters/<名前>` に送信します。初期状態ではすべて空欄で、送信しません。

| 型 | 値 |
| --- | --- |
| Int | 心拍数（0〜255） |
| Float | 心拍数 / 255（0〜1） |
| Float | 同じ範囲を -1〜1 に変換した値 |
| Bool | 心拍数を受信中なら true |

### 送信のタイミング

値は受信時と 1 秒ごとに送信します。切断時はどちらの取得元でも自動で再接続します。30 秒間受信がないときや切断時は `VRCOSC/Heartrate/Value` に 0、Bool に false を送信し、ほかの追加パラメーターは最後の値のままにします。
このアプリと VRCOSC の心拍数モジュールを同時に使うと値が競合するため、どちらか一方だけを使ってください。

## HRMonitor への送信

BLE 心拍計を使うとき、受信した心拍数を [HRMonitor](https://hr.sjcl.me) の ingest API (`POST /api/ingest/heart-rates`) にも送信できます。

1. HRMonitor の設定ページで ingest トークン (`hrm_...`) を発行します。
2. 取得元で「BLE 心拍計」を選び、「HRMonitor に送信」をオンにしてトークンを入力します。ホストの既定値は `hr.sjcl.me` です。
3. 「接続」を押すと、心拍計から値が届くたびに受信時刻 (`recorded_at`) を付けて 1 件ずつすぐに送信します。

- 送るのは心拍計から実際に届いた値だけで、OSC の 1 秒ごとの再送分は送りません。
- 送信に失敗した値は保持し、受信時刻のまま後でまとめて再送します（最大 60 件ずつ、24 時間以内の値のみ）。
- トークンが無効 (401) のときは送信を止めます。OSC 送信は続きます。
- Pulsoid を取得元にしているときは送信しません（HRMonitor は Pulsoid から直接受け取れるため）。

## 自動起動

GUI の「自動起動」で、次のどれか 1 つを選べます。

| 選択肢 | 動作 |
| --- | --- |
| オフ | 自動起動しません |
| ログイン時に起動 | OS にログインしたときに起動します（Windows: レジストリの `Run`、macOS: LaunchAgent、Linux: `~/.config/autostart`） |
| SteamVR と同時に起動 | SteamVR の起動時に起動します（Windows / Linux のみ） |

自動起動したときは、取得元やトークンなどの設定がそろっていれば自動で接続します。
アプリを別のフォルダーに移した場合も、一度手動で起動すれば登録先が新しい場所に更新されます。

### SteamVR と同時に起動

SteamVR にオーバーレイアプリとして登録し、自動起動をオンにします。SteamVR の設定の「起動時のオーバーレイアプリ」でも切り替えられます。

- 登録には Valve の `openvr_api`（配布ファイルに同梱、BSD-3-Clause、`LICENSE-openvr.txt`）を使います。実行ファイルと同じフォルダーに置いたままにしてください。
- SteamVR が起動していない状態で登録・解除すると、SteamVR が起動することがあります。
- ソースからビルドした場合は、`packaging/openvr/fetch.sh` で `openvr_api` を取得し、実行ファイルと同じフォルダーに置いてください。

## 設定ファイル

Windows では `%APPDATA%\MultiHROSC\config.json`、Linux では `~/.config/MultiHROSC/config.json`、macOS では `~/Library/Application Support/MultiHROSC/config.json` に保存します。
SteamVR と同時に起動するときは、同じフォルダーに `multihrosc.vrmanifest` も置きます。
トークンは暗号化せずに保存するため、このファイルを他人に渡さないでください。
