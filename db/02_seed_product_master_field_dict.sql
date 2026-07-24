-- Product Master AI Demo: standard field dictionary seed data
-- This script is safe to re-run. Existing rows are updated by field_code.

MERGE INTO product_master_field_dict target
USING (
  SELECT 'product_id' field_code, 1 display_order, '商品ID' japanese_name, '商品を一意に識別するID' logical_name, 'string' data_type, 'Y' required_flag, 0.90 auto_apply_threshold, q'~["商品ID","商品管理番号","管理番号","商品コード","品番","ID","item id","product id"]~' synonyms, '英数字、管理番号、商品コード' value_hints, '自社商品マスタ上で商品を識別する主キーまたは管理番号。' description FROM dual
  UNION ALL SELECT 'sku', 2, 'SKU', '販売SKU・店舗SKU', 'string', 'N', 0.88, q'~["SKU","店舗SKU","販売SKU","商品SKU","seller sku"]~', '英数字、ハイフン、店舗別コード', '販売単位や店舗別の商品管理コード。' FROM dual
  UNION ALL SELECT 'product_name', 3, '商品名', '商品タイトル・品名', 'string', 'Y', 0.90, q'~["商品名","品名","商品タイトル","タイトル","名称","商品名称","item name","product name"]~', '長めの文字列、ブランド名や型番を含むことが多い', 'ECサイトや帳票に表示する商品名。' FROM dual
  UNION ALL SELECT 'product_description', 4, '商品説明', '説明文・キャッチコピー', 'text', 'N', 0.82, q'~["商品説明","説明","説明文","仕様","スペック","キャッチコピー","コメント","紹介文","description","catch copy"]~', '文章、特徴、用途、訴求文', '商品の説明文、特徴、用途、訴求文。' FROM dual
  UNION ALL SELECT 'jan_code', 5, 'JANコード', 'JAN・バーコード', 'string', 'N', 0.94, q'~["JAN","JANコード","バーコード","GTIN","EAN","jan code","barcode"]~', '8桁または13桁の数字', 'JAN/GTINなどの商品識別コード。' FROM dual
  UNION ALL SELECT 'maker', 6, 'メーカー', '製造元', 'string', 'N', 0.90, q'~["メーカー","メーカー名","製造元","製造会社","会社名","maker","manufacturer"]~', '会社名、製造元名', '商品を製造するメーカー名。' FROM dual
  UNION ALL SELECT 'brand', 7, 'ブランド', 'ブランド名', 'string', 'N', 0.88, q'~["ブランド","ブランド名","ブランドメーカー","商標","brand"]~', 'ブランド名、シリーズ名', '販売上のブランド名。メーカーと異なる場合がある。' FROM dual
  UNION ALL SELECT 'product_category', 8, '商品カテゴリ', '標準商品カテゴリ', 'string', 'N', 0.82, q'~["商品カテゴリ","カテゴリ","分類","ジャンル","ジャンルID","カテゴリー","category","genre"]~', 'カテゴリ名、階層、ジャンルID', '商品マスタ上の商品分類。ECモールのジャンルや仕入先分類から推定する。' FROM dual
  UNION ALL SELECT 'maker_category', 9, 'メーカーカテゴリ', 'メーカー独自分類', 'string', 'N', 0.84, q'~["メーカーカテゴリ","メーカー分類","メーカー商品分類","仕入先分類","メーカー品種"]~', 'メーカー独自の分類、部品カテゴリ', 'メーカーや仕入先が持つ独自の商品分類。' FROM dual
  UNION ALL SELECT 'price', 10, '販売価格', '売価・販売単価', 'number', 'N', 0.88, q'~["販売価格","売価","販売単価","価格","税込金額","税込価格","金額","price","selling price"]~', '数値、円、税込/税抜価格', 'ECサイトで販売する価格。' FROM dual
  UNION ALL SELECT 'list_price', 11, '定価', 'メーカー希望小売価格・表示価格', 'number', 'N', 0.86, q'~["定価","標準価格","メーカー希望小売価格","希望小売価格","表示価格","参考価格","list price"]~', '数値、標準価格、参考価格', '標準価格、定価、表示価格。' FROM dual
  UNION ALL SELECT 'cost_price', 12, '仕入価格', '仕入単価・卸単価', 'number', 'N', 0.86, q'~["仕入価格","仕入単価","卸価格","卸単価","原価","cost","purchase price"]~', '数値、卸単価、仕入単価', '仕入先からの購入単価。' FROM dual
  UNION ALL SELECT 'tax_type', 13, '税区分', '税込・税抜・軽減税率', 'string', 'N', 0.78, q'~["税区分","税率","税込区分","税抜税込","消費税","tax"]~', '税込、税抜、10%、8%、軽減税率', '価格の税区分。' FROM dual
  UNION ALL SELECT 'stock_quantity', 14, '在庫数', '在庫数量', 'number', 'N', 0.90, q'~["在庫","在庫数","在庫数量","数量","stock","inventory","qty"]~', '整数、個数、在庫', '現在販売可能な在庫数量。' FROM dual
  UNION ALL SELECT 'sales_status', 15, '販売ステータス', '販売可否・公開状態', 'string', 'N', 0.84, q'~["販売ステータス","販売可否","販売状態","公開状態","ステータス","status"]~', '販売中、停止、廃番、公開、非公開', '販売中、停止、廃番などの状態。' FROM dual
  UNION ALL SELECT 'image_url', 16, '商品画像URL', 'メイン画像URL', 'url', 'N', 0.90, q'~["商品画像","商品画像URL","画像","画像URL","メイン画像","image","image url"]~', 'http URL、jpg、png、webp', '商品画像のURL。' FROM dual
  UNION ALL SELECT 'product_page_url', 17, '商品ページURL', '商品詳細ページURL', 'url', 'N', 0.88, q'~["商品URL","商品ページURL","URL","ページURL","リンク","product url","item url"]~', 'http URL、商品ページ', '商品詳細ページや販売ページのURL。' FROM dual
  UNION ALL SELECT 'size', 18, 'サイズ', '寸法・規格サイズ', 'string', 'N', 0.82, q'~["サイズ","寸法","規格","大きさ","長さ","幅","高さ","size","dimension"]~', 'mm、cm、m、S/M/L、寸法表記', '商品のサイズ、寸法、規格。' FROM dual
  UNION ALL SELECT 'color', 19, 'カラー', '色', 'string', 'N', 0.86, q'~["カラー","色","色名","color","colour"]~', '色名、ブラック、ホワイト、ブルーなど', '商品の色。' FROM dual
  UNION ALL SELECT 'release_date', 20, '発売日', '発売年月日・発売年月', 'date', 'N', 0.82, q'~["発売日","発売年月","発売年月日","販売開始日","リリース日","release date"]~', '日付、YYYY/MM、YYYY-MM-DD', '商品の発売日または発売年月。' FROM dual
) source
ON (target.field_code = source.field_code)
WHEN MATCHED THEN UPDATE SET
  target.display_order = source.display_order,
  target.japanese_name = source.japanese_name,
  target.logical_name = source.logical_name,
  target.data_type = source.data_type,
  target.required_flag = source.required_flag,
  target.auto_apply_threshold = source.auto_apply_threshold,
  target.synonyms = source.synonyms,
  target.value_hints = source.value_hints,
  target.description = source.description,
  target.updated_at = SYSTIMESTAMP
WHEN NOT MATCHED THEN INSERT (
  field_code, display_order, japanese_name, logical_name, data_type,
  required_flag, auto_apply_threshold, synonyms, value_hints, description
) VALUES (
  source.field_code, source.display_order, source.japanese_name, source.logical_name, source.data_type,
  source.required_flag, source.auto_apply_threshold, source.synonyms, source.value_hints, source.description
);

COMMIT;
