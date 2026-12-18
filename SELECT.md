# Select｜R0.3.1

## 契約と使用例

対象は Core の `GET table.rows` と `CALL table.stats`。スキーマは許可された列名から `(型名, null許可)` への辞書で、全列必須。対応列型は int64 の `int`、Unicode の `string`、`bool`。集計は整数列の有効値の合計・有効件数・対象件数を返す。有効値がなければ合計は null。

```python
import slcore

schema = {'id':('string',False), 'value':('int',True)}
rows = [{'id':'a','value':2}, {'id':'b','value':3}, {'id':'c','value':None}]
req = {
    'op':'GET', 'target':'table.rows',
    'select':{
        'filter':{'not':{'field':'value','operator':'is_null'}},
        'order':[{'field':'value','direction':'desc','nulls':'last'}, {'field':'id'}],
        'range':[0,2], 'limit':1, 'fields':['id']},
    'constraints':{'max_rows':1}}
assert slcore.execute(req, rows, schema)['payload'] == [{'id':'b'}]
```

- filter は eq、ne、lt、le、gt、ge、in、is_null と、空でない and／or 配列、単一式の not をサポート。入れ子は32階層まで。in は同じ型の非 null 値の配列を取り、空配列は常に不一致。比較と in は行の null に対して偽。not は真偽を反転するので null を除く場合には例のように is_null を明示する。文字列は大小を区別し、Unicode 符号位置順。bool と int は別型。
- order は重複しない列の優先順リスト。direction は asc（既定）／desc、nulls は first／last（既定）。同順位は入力の通し順で一意に確定する。省略時は入力順。呼出側は同じ版の行順を維持すること。
- 抽出・整列後、0始まりの半開区間 range と limit を適用し、最後に fields を反映する。返却対象の行数が max_rows を超えれば LIMIT_EXCEEDED。暗黙の切り詰めはしない。limit が0なら入力行を読まない。order 未指定で上限到達後は走査を停止。order 指定時は取得元の全行を走査し、必要な先頭範囲と上限検出分までの候補を保持する。全件を整列して返す場合は全候補分のメモリを使用する。
- `slcore.inline` は UTF-8 の JSON bytes を受け取る。整数の絶対値が 9007199254740991 を超える場合は符号付き十進文字列を用いる。重複キー、型の混在、非対応の列・演算子を拒否する。ローカル JSON Lines ファイルは元の int64 数値のまま扱う。

## 版付きページ取得

`adapter.page` は許可済みの POSIX 通常ファイルを対象とする。要求ごとに資産と操作の権限を再確認する。下記の `grants` は `{('a','table.rows'):(認可済みバイナリファイル, schema)}`。複数ページを読む間、呼出元が読み取り専用の固定ファイルを維持する。

```python
import adapter

probe = dict(asset='a', op='GET', target='table.rows', select={'limit':0})
rev = adapter.execute(probe, grants, budget=0)['rev']
query = dict(req, asset='a', expected_rev=rev)
cursor = None
while True:
    part = adapter.page(query, grants, budget=100000, page_size=1, cursor=cursor)
    if part['status'] != 'OK':
        raise RuntimeError(part['error']['code'])
    print(part['payload'])
    cursor = part.get('cursor')
    if cursor is None:
        break
```

page_size は正整数。range と limit は選択全体に適用し、max_rows と読取予算 budget（バイト）は1回のページ取得に適用する。次ページの有無を確かめるため最大1件の追加候補を調べる。各取得は元ファイルを先頭から走査するため、多数のページをまとめて使う場合は一括取得の負荷と比較する。

cursor は版・次の位置・照合用ハッシュを含む。相関ID以外の要求内容・列スキーマ・次の位置を照合する。ハッシュの用途は取り違えの検出に限り、権限を付与しない。stat 比較は変更検知の補助であり、並行更新に対するスナップショット分離を提供しない。版違いは CONFLICT、カーソル不一致は STALE_REFERENCE となる。異なる版のページを結合しない。
