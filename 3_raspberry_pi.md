# Raspberry Pi 3階層ネットワーク構成メモ（実機・ハイブリッド運用版）

実機センサ（BBC micro:bit + Webカメラ）とダミーシミュレーションのハイブリッド運用を前提とした、個人エッジ層（`mod`）・空間集約層（`mid`）・全体統括層（`top`）の機能配置、データフロー、および運用仕様の整理です。

---

## 1. `mod`（個人エッジ層：`module_node.py` + BBC micro:bit）

* **担当機能**
  * **生体センサ計測（2分間セッション）**
    * micro:bit（MakeCodeファームウェア）の **Button A** で計測開始（`#START`）、$120\text{ s}$ 経過による自動停止または **Button B** で手動停止（`#STOP`）。
    * USBシリアル（$115200\text{ bps}$, $5\text{ Hz}$）で `GSR`（P0）・耳クリップ心拍 `BPM`（P1）・サーミスタ `Temp`（P2）を取得し、同時にUSB Webカメラのフレーム間差分（OpenCV）から呼吸数（`resp_rate_min`）を算出。
  * **実機／ダミー自動切替とホットプラグ対応**
    * 起動時および待機中に micro:bit（`VID 0x0D28`）を自動検出し、未接続時はシミュレーションモード（`sim_mode`）へ自動移行、USB接続時は実機モードへ自動復帰。
    * 常時稼働の制御用HTTPサーバ（ポート `8002`）を備え、ダミーノードに対する外部からの一括開始・停止（`POST /start`, `POST /stop`）およびデータ初期化（`POST /reset`）に対応。
  * **計測中の在室部屋ロック**
    * `#START` から `#STOP` の完了までは接続先 `mid` を固定し、BLE RSSIの揺らぎやWeb UI操作によってセッション途中で所属部屋が切り替わるのを防止。
  * **計測完了後の micro:bit LED 移動ナビゲーション**
    * 2分間計測が完了した待機状態（アイドル時）にのみ Top Pi の `/api/route` を参照し、移動推薦がある場合はUSBシリアル経由で `MOVE:<cur>:<sug>` を送信。
    * micro:bit の $5 \times 5$ LEDマトリクスに **`[現在部屋番号(1,2,3) → ・ → 推奨部屋番号(1,2,3)]`** をループ表示し、次回の計測開始（Button A）・部屋移動完了・リセット時に `CLEAR` を送信して消灯。
  * **個人ベースライン正規化と適応度スコア算出**
    * 直近 $50$ セッションを保持するリングバッファ（`collections.deque`）から第25パーセンタイルと標準偏差を算出し、Zスコア正規化を実施（$5$ セッション未満時はデフォルト統計量を使用）。
    * 時系列の傾きと直前差分（`slope + delta`）から適応度スコア（`adaptability_score`）を算出。通信断時は `_unsent.jsonl` に退避し復旧後に再送。
* **上位層（`mid`）へ送るデータ**
  * 2分間計測サマリー（`eda_peaks_2min`, `mean_bpm`, `resp_rate_min`, `mean_temp_c`、正規化ベクトル `norm_vec`、適応度スコア、所属部屋ID）
  * 5秒間隔のライブハートビート（`is_recording`, `recording_elapsed_s`, `sim_mode`, 最新計測キャッシュ）

---

## 2. `mid`（空間・ルーム層：`middle_node.py`）

* **担当機能**
  * **自室環境計測とBLE近接スキャン**
    * 自室の現在室温（`RmTemp`）の取得、および各 `mod` が発信するBLEビーコンの RSSI スキャン結果の収集・Top Pi への送信。
  * **戦略別空間文脈ベクトル算出とコンフリクト検知**
    * 自室に在室する全 `mod` の正規化ベクトルと優先度重みから、`Equality`・`Equality With Weight`・`Fairness` の各空間文脈ベクトルを算出。
    * 単純和ベクトルとのコサイン類似度が $0.95$ 未満の場合にコンフリクト発生と判定し、外れ値参加者（`conflict_outlier`）を特定。
  * **室内環境制御**
    * 在室人数に基づく混雑度（`crowdedness`）算出、支配的ストレス感情に応じたデバイス設定および目標室温（`ac_target_temp_c`）の決定。
* **上位層（`top`）・下位層（`mod`）との連携**
  * 空間文脈ベクトル、室温、混雑度、コンフリクト検知アラート、配下 `mod` の計測状態・サマリーを `top` へ集約送信。
  * `top` からの初期化指令（`/api/reset`）を配下の全 `mod` へ中継。

---

## 3. `top`（全体統括層：`top_node.py`）

* **担当機能**
  * **動的ルーティングと計測中ロック**
    * 各 `mid` からの BLE RSSI とヒステリシス閾値（`BLE_HYSTERESIS_DBM`）に基づく自動在室判定（`AUTO (BLE)`）、および手動部屋割当（`/api/assign`）を管理。
    * `is_recording` 中の `mod` に対しては BLE 自動切替を停止し、手動切替APIにも `409 Conflict` を返してセッション中の部屋移動をブロック。
  * **全室横断の最適移動先ルーム推薦**
    * コンフリクト発生時、参加者の体表温特性（`Heat-Sensitive`: $\ge 36.0^\circ\text{C}$ / `Cold-Sensitive`: $< 36.0^\circ\text{C}$）と室温閾値（$23.0^\circ\text{C}$）のミスマッチ、活性ストレス感情（`Anxiety`, `Displeasure`, `Anger`）、他室の重点感情・混雑度を比較して最適移動先を算出。
    * 参加者ごとに計測開始時刻がずれる運用（非同期開始）を考慮し、先に計測を終えて待機中の `mod` も、後続参加者の計測完了によって新たにコンフリクトが検知されたタイミングで `/api/route` ポーリング経由で移動推薦を受け取り LED 表示を更新可能。
  * **Webダッシュボード（`/rooms`）と統合ログ管理**
    * 各参加者の計測状態（`● RECORDING` 経過秒数・`[SIM]` 表示）、`LOCKED` バッジ（計測中は部屋切替ボタンを自動無効化）、バイタル・温熱快適性・ストレス種別、移動推薦をリアルタイム表示。
    * 全実験ログ（`TOP_master_readings.csv`, `TOP_participant_sessions.csv`, `TOP_room_context_log.csv`, `TOP_room_routing_log.csv`, `TOP_ble_rssi_log.csv`, `TOP_capture_events.csv`, 生 $5\text{ Hz}$ データ `raw_sessions/`）の記録と一括ZIPダウンロード（`/api/export.zip`）、および2段階確認付きの全階層データ初期化（`/api/reset`）を提供。

---

## 4. 実装・運用上の重要ポイント

* **イベント駆動＋定期ハートビートのハイブリッド構成**
  * 2分間計測完了時の即時送信（イベント駆動）と $5\text{ s}$ 間隔のステータス同期（ハートビート）を組み合わせ、非同期に開始・終了する複数ノードの状態をリアルタイムに集約。
* **固定長バッファと異常値ガード**
  * `collections.deque(maxlen=50)` による固定メモリ運用に加え、標準偏差 $\sigma = 0$ 時のゼロ除算回避と欠損値（`NaN`）スキップ処理を実装。
* **Ubuntu環境でのシリアルポート保護**
  * Bottom Pi 側で `ModemManager` を停止・無効化し、micro:bit の USB シリアルポート（`/dev/ttyACM0`）が OS のプローブ処理に占有されて切断される問題を防止。
* **Macからのダミーノード一斉計測トリガー**
  * Top Pi の `/api/status` から `sim_mode: true` のノード IP のみを自動抽出し、`POST http://<MOD-IP>:8002/start` を送信することで、実機 micro:bit 接続ノードに影響を与えずにダミーノードのみ一斉に2分間計測を開始可能。