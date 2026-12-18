# キャッシュと差分搬送 R0.3.1

IO-04 R0.8 §§5～8、11 に対応するローカルの不変バイト列用機能。標準ライブラリのほかに同梱の slcore を使う。テストは `python -m unittest -v test_reuse` で実行する。

## 条件と失効

`Key(target, schema, selection, access)` の4項目と版は空でない文字列。呼出側が対象、Schemaとその版、取得条件、現在の認可範囲を確定する。選択条件には列・絞込み・順序・範囲・符号化など、結果に影響する設定を含める。全範囲を示す記号は契約で固定する。access は利用主体と権限世代を区別できる非機密の識別子にする。認証情報を各項目に含めない。

Cache はプロセスのメモリ内にあり、操作ごとにロックする。既定上限は実体の合計8 MiBと128件。管理情報や外部で保持中の値は容量計算に含まない。期限切れを除き、必要時には最終参照が古いものから削除する。now と expires は同じ時計の秒数で、now が expires 以上なら失効する。期限にはデータ鮮度と認可期限のうち早い方を使う。許可の確認はキャッシュ参照前に行う。

- get は全条件が一致するときだけ bytes を返す。未登録・期限切れは None。空の bytes は有効な値。
- put は登録すると True、容量超過や期限切れなら False。既存の有効版と内容が矛盾すれば CONFLICT。イミュータブルな bytes だけを登録する。
- invalidate(key, rev) は特定版、invalidate(key) は同条件の全版、clear() は全件を削除する。版や権限の変更時は呼出側でキーを更新し、必要な失効処理を行う。既に渡した bytes は回収できない。

## 受信と確定の例

```python
from reuse import Cache, Key, make_delta, apply_delta

key = Key("meter:1", "bytes@1", "[0,65536)", "reader-A/acl-7")
cache = Cache()
old = b"x" * 65536
new = b"A" + old[1:-1] + b"B"
cache.put(key, "r1", old, expires=60, now=1)

patch = make_delta(key, "r1", old, "r2", new)
base = cache.get(key, "r1", now=2)
if base is not None:
    result = apply_delta(key, "r1", base, "r2", patch, max_result_bytes=65536)
    assert result == new
    cache.put(key, "r2", result, expires=60, now=3)
```

## 差分契約

- 物理バイト列の旧版と新版を送信側で比較する。等長時には4 KiBごとに変更領域を分離し、各領域の共通の先頭・末尾を省く。異なる長さや変更領域の過多では、共通の先頭と末尾の間を1区間として扱う。差分は最小長とは限らない。搬送量は符号化後の差分全体で評価し、全量取得は許可済みの場合に限る。
- 版1の UTF-8 JSON は version、binding、base_rev、rev、base_sha256、sha256、edits の7項目を持つ。binding は上のキー4項目を順に並べた配列の、空白なし・非ASCII文字保持の UTF-8 JSON に対する SHA-256。旧版と新版のハッシュは各実体のバイト列を対象とする。各編集は旧版の開始位置、終了位置、標準Base64置換列の順。半開区間、昇順、重なりなし、最大1024件。
- 呼出側が受信する差分のバイト上限を事前確認する。apply_delta はキー・版・旧版の内容、全編集位置と展開後総容量を確かめ、新版のハッシュが一致してから bytes を返す。途中結果の確定、キャッシュ更新、無断の再取得はしない。失敗時は STALE_REFERENCE（条件・版不一致）、INTEGRITY_ERROR（内容不一致）、LIMIT_EXCEEDED（展開後上限超過）等の ContractError を返す。
- ハッシュは転送ミス検出用。送信元の認証、改変に対する真正性、認可は別途信頼済みの経路で保証する。差分生成と復元はメモリ内処理のため、旧版・新版・差分・一時領域の合計を考慮する。
