# 漢検 書き取り練習 - Render + MongoDB Atlas版

## ローカル起動

必要環境: Node.js 20.19.0以上（RenderではNode.js 22を使用）

```bash
npm install
npm start
```

ブラウザで http://localhost:10000 を開きます。

MongoDBを設定しない場合はローカル試作用のメモリ保存で起動します。再起動するとアカウント・学習記録などは消えます。

## MongoDB Atlasを使う場合

1. MongoDB AtlasでFreeクラスターを作成する。
2. Database Accessでアプリ用データベースユーザーを作成する。
3. Network AccessでRenderサービスのOutbound IPアドレスを許可する。
4. Connect > DriversからNode.js用の接続文字列を取得する。
5. RenderのWeb Serviceに次の環境変数を設定する。

| Key | Value |
|---|---|
| `MONGODB_URI` | Atlasの接続文字列（パスワードを含むため公開しない） |
| `MONGODB_DB_NAME` | `kanken` |

接続文字列中のユーザー名・パスワードに記号が含まれる場合はURLエンコードが必要です。

## MongoDBに保存するデータ

- `users`: ユーザー名、パスワードハッシュ、ソルト
- `profiles`: レート、レベル、経験値、勝敗、称号、実績
- `study_records`: 学習結果、回答時刻、正誤、所要時間
- `reward_events`: 報酬の重複付与を防ぐイベントID
- `verified_players`: 級別オンライン対戦ランキング
- `chat_messages`: チャット履歴（直近100件を保持）
- `sessions`: ログインセッション（期限切れデータはTTLインデックスで削除）

MongoDBが設定されている場合、接続に失敗したときは一時メモリ保存へ黙って切り替えず、サーバー起動を失敗させます。誤って本番データが保存されない状態で稼働することを防ぐためです。

## Render

このリポジトリには`render.yaml`を含めています。RenderでBlueprintとして読み込むか、Web Serviceを作成して次の値を指定してください。

- Build Command: `npm install`
- Start Command: `npm start`
- Health Check Path: `/health`
- Region: Singapore
- Environment: `MONGODB_URI`（Secret）、`MONGODB_DB_NAME=kanken`

## 現在の実装範囲

- ユーザー名＋パスワード登録・ログイン（scryptハッシュ、HttpOnly Cookie）
- アカウント、プロフィール、学習結果、苦手分析、学習カレンダー
- レートランキング、称号・実績
- 通常チャット履歴
- クイックマッチ、プライベートルーム対戦
- ルーム内の参加者・準備状態・対戦結果

プライベートルーム、進行中の対戦、待機キュー、ボスの進行状態はリアルタイム処理のためメモリ保存です。サーバー再起動をまたいで対戦を再開する機能はありません。

## 注意

- PostgreSQLからの自動データ移行は行いません。新しいMongoDBデータベースとして開始します。
- MongoDB Atlas Freeは最大512MB、7日間あたり受信10GB・送信10GB、最大100 read/write operations/秒の制限があります。30日間接続がない場合は自動停止することがあります。利用状況をAtlasで定期的に確認してください。
- 公開前に実ブラウザで複数アカウントの登録、ログイン、学習記録、チャット、対戦を確認してください。
- 本番運用に向けて、ログイン試行のレート制限、CSRF対策、セッション管理、複数インスタンス構成、バックアップ方針などの追加確認が必要です。
