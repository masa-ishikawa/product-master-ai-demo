# Product Master AI Demo

JANコードを使った公開情報検索・OCI Generative AIによる商品情報補完、仕入先データの標準項目マッピング、品質検査、重複候補検出をまとめたFlaskデモです。

このリポジトリには認証情報を含めません。OCI API秘密鍵、ADB Wallet、ADBパスワードは各VMにだけ配置し、`config.env` に設定します。

## 構成

- `product_master_ai_demo.py`: Flaskアプリケーション
- `templates/`: 画面テンプレート
- `requirements.txt`: Python依存ライブラリ
- `config.env.example`: VM固有の設定テンプレート
- `samples/`: 仕入先データのマッピング自動提案用Excelサンプル

## Oracle Linux VMへの導入

```bash
sudo dnf install -y python3 python3-pip git
git clone https://github.com/masa-ishikawa/product-master-ai-demo.git ~/product-master-ai-demo
cd ~/product-master-ai-demo
python3 -m venv venv
source venv/bin/activate
python3 -m pip install --upgrade pip
python3 -m pip install -r requirements.txt
```

`python3 -m venv` が利用できない場合は、利用可能なPython 3.9以降とvenvパッケージをインストールしてください。

### Git未導入またはclone失敗後の復旧

`git: command not found` のまま先に `mkdir` や `venv` 作成をした場合、リポジトリのファイルがまだ取得されていないため、`requirements.txt` は見つかりません。既存の `venv` を残したまま復旧するには、以下を実行します。

```bash
sudo dnf install -y git
cd ~/product-master-ai-demo
git init
git remote add origin https://github.com/masa-ishikawa/product-master-ai-demo.git
git fetch origin main
git checkout -B main origin/main

source venv/bin/activate
python3 -m pip install -r requirements.txt
```

## 設定

設定テンプレートを複製します。`config.env` は `.gitignore` によりGit管理されません。作成後、下記の設定を `config.env` に記載してください。

```bash
cp config.env.example config.env
chmod 600 config.env
```

最低限、以下を設定してください。

```text
OCI_COMPARTMENT_ID=<GenAIを利用するコンパートメントOCID>
OCI_AUTH_TYPE=API_KEY
OCI_CONFIG_FILE=~/.oci/config
OCI_CONFIG_PROFILE=DEFAULT
```

API Key認証では、OCI設定ファイルと秘密鍵を実行ユーザーのホーム配下に置きます。

最初にOCI設定用フォルダを作成し、権限を限定します。

```bash
mkdir -p ~/.oci
chmod 700 ~/.oci
```

```text
~/.oci/config
~/.oci/<API秘密鍵ファイル>
```

`~/.oci/config` の `key_file` は、上記の秘密鍵を指すようにします。秘密鍵・OCI設定ファイルをリポジトリへ追加してはいけません。

Compute VMのインスタンス・プリンシパルを使う場合は、`config.env` の認証設定を次に変更します。API秘密鍵と `~/.oci/config` は不要です。

```text
OCI_AUTH_TYPE=INSTANCE_PRINCIPAL
```

VMを含むDynamic Groupへ、対象コンパートメントのGenAI利用権限を付与してください。

```text
Allow dynamic-group <dynamic-group-name> to use generative-ai-chat in compartment <compartment-name>
Allow dynamic-group <dynamic-group-name> to use generative-ai-text-embedding in compartment <compartment-name>
```

## ADB標準項目辞書（任意）

仕入先データマッピングは、ADB接続が未設定または失敗した場合も、アプリ内のローカル辞書で動作します。ADBの `product_master_field_dict` テーブルを使う場合のみ、以下を行います。

1. ADB WalletをVMの指定パスに展開します。例: `~/product-master-ai-demo/Wallet_SEZ0VDU90UAGHSE2/`
2. `config.env` の `PRODUCT_MAPPING_ADB_*` を設定します。
3. Walletと設定ファイルの権限を限定します。

```bash
chmod 700 ~/product-master-ai-demo/Wallet_SEZ0VDU90UAGHSE2
chmod 600 ~/product-master-ai-demo/Wallet_SEZ0VDU90UAGHSE2/*
chmod 600 config.env
```

ADB接続確認:

```bash
set -a
source config.env
set +a
python3 -c "import product_master_ai_demo as p; c=p.get_db(); cur=c.cursor(); cur.execute('SELECT 1 FROM dual'); print(cur.fetchone()); cur.close(); c.close()"
```

### 標準項目辞書テーブルの作成

初めてADB辞書を利用する場合は、次を実行します。SQLclの導入は不要です。接続ユーザーにはテーブル作成権限が必要です。

```bash
cd ~/product-master-ai-demo
source venv/bin/activate
set -a
source config.env
set +a
python3 - <<'PY'
from pathlib import Path
import product_master_ai_demo as p

conn = p.get_db()
cur = conn.cursor()

try:
    ddl = Path("db/01_create_product_master_field_dict.sql").read_text()
    cur.execute(ddl.rsplit("\n/", 1)[0].strip())

    seed = Path("db/02_seed_product_master_field_dict.sql").read_text()
    cur.execute(seed.rsplit("\nCOMMIT;", 1)[0].strip().rstrip(";"))
    conn.commit()

    cur.execute("SELECT COUNT(*) FROM product_master_field_dict")
    print("登録件数:", cur.fetchone()[0])
finally:
    cur.close()
    conn.close()
PY
```

`登録件数: 20` と表示されれば成功です。`02_seed_product_master_field_dict.sql` は `MERGE` を使うため、項目辞書を最新化したいときも再実行できます。

## ネットワーク設定

VMのOSファイアウォールでTCP 5011を許可します。

```bash
sudo firewall-cmd --zone=public --permanent --add-port=5011/tcp
sudo firewall-cmd --reload
sudo firewall-cmd --list-ports
```

OCIのVCN Security ListまたはNSGにも、TCP/5011への受信ルールを追加してください。検証時は送信元を自分のグローバルIPに限定することを推奨します。

待受確認:

```bash
sudo ss -lntp | grep 5011
```

`0.0.0.0:5011` が表示されれば、外部からの接続を受け付ける状態です。

## 起動

VM上では、venvを有効化せずに次の1行で起動できます。

```bash
cd ~/product-master-ai-demo
set -a && source config.env && set +a && venv/bin/python product_master_ai_demo.py
```

起動後は `http://<VMのPublic IP>:5011/` を開きます。JAN `4549995677539` で動作確認できます。

OCI Compute上では、起動時にIMDS v2とVNIC情報からPublic IPを取得できた場合、ログに `Public: http://<Public IP>:5011/` と表示します。自動取得できない場合は、`config.env` に次を設定すると明示的に表示できます。

```text
PRODUCT_MASTER_DEMO_PUBLIC_HOST=<VMのPublic IPまたはホスト名>
```

```bash
curl -sG --data-urlencode 'jan=4549995677539' \
  http://localhost:5011/api/product-search/enrich | python3 -m json.tool
```

## 仕入先データのマッピング自動提案用サンプル

以下のサンプルExcelをリポジトリに含めています。GitHub画面から個別にダウンロードするか、リポジトリをcloneした後にローカルの `samples/` フォルダから利用できます。いずれも架空のサンプルデータです。

- `samples/ec_mall_products.xlsx`: ECモールの商品データ（12列・5件）
- `samples/supplier_wholesale_products.xlsx`: 卸売仕入先の商品データ（13列・5件）

アプリの「仕入先データのマッピング自動提案」を開き、`Excel/CSVを選択` からどちらかのファイルをアップロードしてください。列名と値のサンプルをもとに、標準商品マスタ項目へのマッピング候補が表示されます。

## 確認とトラブルシューティング

ADB標準項目辞書の実際のデータソースを確認します。

```bash
curl -s http://localhost:5011/api/fields | python3 -m json.tool
```

- `dictionary.source` が `adb`: ADBの辞書テーブルを使用中
- `dictionary.source` が `local_fallback`: ローカル辞書を使用中

GenAI補完のエラーは、JAN補完APIの `ai_enrichment.error` に返されます。OCI設定、Dynamic Group/IAMポリシー、コンパートメントOCID、モデルとリージョンを確認してください。

## セキュリティ上の注意

- `config.env`、`~/.oci/`、秘密鍵、ADB Walletはコミットしないでください。
- 公開IPでの検証後は、Security List/NSGの送信元CIDRを必要なIPに絞ってください。
- 本番用途ではFlask開発サーバーではなく、Gunicornとリバースプロキシを使用してください。
