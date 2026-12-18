# 型付き搬送の利用方法

IO-04 R0.8 §4・11 と共通I/O R0.2 §2 の Python 向け実装。送信者と受信者が事前に合意した同一のスキーマを使う。受信データから許可条件やスキーマを自動採用しない。

```python
from decimal import Decimal
from typed_io import validate_native, encode, decode

schema = {
    "id": "sample.voltage", "version": "1.0.0", "type": "table",
    "fields": {
        "n": {"type": "int", "constraints": {"min": 0}},
        "v": {"type": "decimal", "precision": 6, "unit": "V", "nullable": True},
        "note": {"type": "string", "required": False}
    }
}
rows = [{"n": 2**60, "v": Decimal("1.500")}, {"n": 2**60+1, "v": None}]
assert validate_native(rows, schema) is rows
raw = encode(rows, schema)
assert decode(raw, schema) == rows
```

- `validate_native` は型と制約を検査し、既定値の適用が不要なら同じオブジェクトを返す。呼出側が所有権、変更の排他、参照寿命を保証する。
- `encode` は UTF-8 JSON の bytes、`decode` は型を復元した Python 値を返す。単体の `loads(raw)` はJSON構文と搬送可能な値のみを検査し、文字列からの型推定はしない。重複キー、孤立サロゲート、不正UTF-8、非有限数、binary64 のゼロへのアンダーフローは拒否する。JSONは深さ64以下、スキーマは32段まで。アプリケーションで必要な入力サイズ制限は受信前にかける。
- スキーマと制約値は信頼済みの Python 値。IDや版を明示する場合は空でない文字列。スキーマを自動変換・採用する機能は持たない。

| type | 契約 |
|---|---|
| null、bool | None、bool を保持。整数との相互変換なし |
| int | 符号付き64ビット。絶対値が 9007199254740991 を超える場合だけ符号付き十進文字列。先頭の +、冗長な0は不可 |
| float | 有限 binary64。整数との暗黙変換なし |
| decimal | 有限な Decimal。指数と末尾の0を保持する十進文字列。precision 指定時は係数の最大桁数を検査 |
| string、bytes | Unicode文字列、標準Base64の正規形（必要な末尾の = を含む） |
| date、datetime | YYYY-MM-DD、または日付と時刻を T でつなぎ、Z か ±hh:mm を付ける。秒必須、小数秒は最大6桁。時刻帯名や fold 属性は搬送しない |
| record、reference | fields に各項目のスキーマを記載。reference の対象・版・経路等は契約側で定義し、参照権限や有効性は解決処理で確認 |
| array | items が各要素のスキーマ。Python list |
| table | fields は列ごとの型。layout の既定は rows でレコードの list。columns は全列必須の辞書で各値は同じ長さの list |

fields の項目は原則必須。required が false なら省略可能で、default があれば省略時だけ適用する。nullable の既定は false。明示した null を既定値に変えない。未知のデータ項目や未対応の制約は拒否する。extensions は名前空間付きの任意メタデータに限定し、unit は単位ラベルとして扱う。必須制約は extensions に置かない。

constraints は数値・日付・日時の min / max、文字列の文字数・bytes のバイト数・配列の要素数・表の行数に対する min_length / max_length、スカラーの enum をサポートする。上限と下限は境界を含む。検査失敗は slcore.ContractError。単体試験は `python -m unittest test_typed_io -v` で実行する。
