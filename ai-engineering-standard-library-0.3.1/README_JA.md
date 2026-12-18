# 標準ライブラリ統合版 R0.3.1 ｜ IO-04 Bus 拡張

2026-12-18 JST。配布物 R0.3.1、Bus論理交換版 0.3.0、参照仕様 IO-04 R0.8・共通I/O R0.2。対象は Python 3.12 のローカル接続。R0.3を展開し、配布内容を照合して修正した。移行時には成果物の送受信を新版に統一する。詳細は REPORT.md を参照。既存製品は変更していない。

## 確認方法

Linux、Python 3.12 で展開先を作業ディレクトリにする。Busは標準機能のみで利用できる。成果物を含む全回帰には requirements.txt の依存と Noto Sans CJK JP を使用する。Node.js がある場合は異言語往復も測定する。

```bash
sha256sum -c SHA256SUMS
python -B -m unittest -v
python -B bench_paths.py > rerun-paths.json
python -B bench_reuse.py > rerun-reuse.json
```

判定は REPORT.md、全試験ログは tests.txt、計測値は paths.json と reuse.json に収録。BASELINES.txt は別保管の元資料・旧版の照合値。検証済みの実装範囲と製品採用を分ける。

## 利用例

下の例はローカル合成試験。実接続時は authorize を製品側の最新の権限・版照会に置き換える。access は権限範囲とその世代の識別子。秘密情報は含めない。

```python
from bus import Channel, Cache
def permits(k, rev):
    return k.target == 'example' and k.access == 'reader-v1' and rev in ('r1','r2')

options = dict(target='example', rev='r2', access='reader-v1', authorize=permits,
               allowed=('binary','patch'), ttl=30, monitor=True,
               limits={'max_payload_bytes':8192,'max_result_bytes':8192})
tx = Channel(**options, cache=Cache())
rx = Channel(**options, cache=Cache())
base = b'a' * 8192
for c in (tx, rx):
    now = c.wall()
    c.cache.put(c.key,'r1',base,now=now,expires=now+30)
new = base[:-1] + b'b'
result = rx.fetch(lambda: tx.send(new,base_rev='r1'))
assert result == new and tx.stats['route']=='patch'
assert rx.fetch(lambda: None) == new and rx.stats['hits']==1
```

## 経路と責務

| 入口 | 使い方・参照先 |
|---|---|
| bus.Channel | 送受信双方で同じ対象・選択範囲・契約・Schema・データ版・権限世代を固定する。受信側は許可した組合せだけを受理する。test_routes.py を参照 |
| bus.encode_typed / decode_typed | 型付きJSONの独立利用。CODEC.md に数値、日時、参照、行・列形式の例 |
| bridge.selected_table | 読取予算を渡し、結果の型と範囲を確定。戻り値の Channel と応答から c.receive(r['transfer']) を呼ぶ。Select とページングは SELECT.md |
| Channel.send_file | REF又は実体を生成。受信側にも独立した grants を指定。参照範囲を selection に固定。全体は *、部分は 2:6 のように指定 |
| Cache / make_delta / apply_delta | REUSE.md。明示した基準版と一致する旧データだけを使用。差分専用なら accept={'scope':['DELTA']} を指定 |
| bus.FileStream | 大容量のファイル間転送は STREAM.md。送受信の未処理枠、検査、再開、取消、確定を管理する |
| bridge.artifact_packet | 既存の fulfill で DIRECT 生成した実体・条件世代・構造検査結果・ハッシュを照合。Channel の expected_sha256 は期待するバイト列の小文字SHA-256。成果物では自動設定する。再生成せずに搬送。test_bridge03.py を参照 |
| bus.invoke | 同期関数の ContractError を ERROR、DB確定不明を UNKNOWN に対応付ける。実送信・再試行は行わない |

### 経路選択

allowed は製品またはAdapterが許可した候補名。fixed はそのうちひとつに固定する。accept で mode、encoding、unit、scope、bus、schema、contract を文字列の配列で指定できる。Schema は id@version、既定では型名@1.0.0。契約版の既定は1.0.0。未指定の属性は許可候補内に限定し、空の共通部分は UNSUPPORTED。版変換は自動で行わない。

| 候補名 | 方式 | 符号 | 単位 | 範囲 |
|---|---|---|---|---|
| direct | DIRECT | native | SINGLE | FULL |
| json | INLINE | json | SINGLE | FULL |
| binary | INLINE | binary | SINGLE | FULL |
| reference | REF | json | SINGLE | FULL |
| patch | INLINE | json | SINGLE | DELTA |
| stream | INLINE | binary | STREAM | FULL |
| patch_stream | INLINE | json | STREAM | DELTA |

全型で direct と json を使用できる。ほかの経路は非nullの bytes を対象にする。表・文書をキャッシュや差分に載せる場合は型付きJSONや既存ファイルのバイト列を用意し、対象Schemaと選択範囲を版管理する。Channel は一つの対象版に対する同期接続。DIRECT は所有権移譲方式で、呼出元は移譲後のオブジェクトを変更しない。送受信側が別の信頼境界にあるときは DIRECT を候補から外す。

- fetch は最新認可を照合し、許可済みの有効な完全一致キャッシュがあれば provider を呼ばない。ttl は秒、0で全体の自動保存・取得を無効化。明示した差分基準は有効期限内のみ利用する。失効した権限、要求より古い鮮度、版・選択範囲・Schemaの異なるキャッシュは再利用しない。旧版の参照にも認可が必要。差分ストリームは開始から確定まで同じ基準実体と権限を保持する。
- REF は同一プロセス内の許可済みファイル記述子に限定。メタデータはプロセス鍵によるHMACで改変を検出する。権限は別途照合する。expires は UNIX 秒。ファイル版は stat 由来。固定ファイルを維持し、必要な場合は expected_sha256 に対象範囲の検証済みハッシュを指定。参照由来のキャッシュにも読取権限と版を再確認し、元の期限を超えて保持しない。
- DIRECT優先。bytes のFULLはバイナリを優先する。Costs は同じ単位に換算した転送・読出し・変換単価、参照の固定費、差分処理の下限単価を受け取る。既定は搬送と追加読出しを各1、他を0とした比較用の重み。patch_per_byte が全量搬送の単価以上でバイナリ全量が許可上限内なら差分作成を省ける。FULL を禁止する場合は scope を限定する。復元失敗後の自動全量取得はない。
- タイムアウトは作成時からの秒、deadline は monotonic の絶対秒。取消・失効・時間は境界で協調確認する。進行中のOS処理を強制終了しない。monitor=True で stats に経路と該当カウンタを記録。payload_bytes は生成したPayloadの長さで、途中取消時の実送信量には使わない。
- max_payload_bytes は制御ヘッダを除く全チャンクの符号化合計。max_result_bytes は bytes の場合は復元後、その他の型付きJSONは既定値展開済みの規定JSON表現で数える。DIRECTでバイト上限を保証できない型は許可されたJSONに回すか拒否。max_rows は表・配列の行数。容量制約は結果契約であり、プロセスメモリ全体を制限しない。
- Channel の STREAM は実体のある bytes の分割・再構成で、途中結果は返さない。ファイルを全量メモリに置けない場合は FileStream を使う。再開は同じ生存セッションの検証済みカーソルに限定。別プロセスや再起動後の再開は保証しない。
- 旧 bus.transfer、frames、assemble、delta、bridge.resolve_ref はR0.2互換の低水準API。信頼済みデータを前提とする。新規の経路交渉と参照取得は Channel を使用する。外部サービス認証、配送、業務承認、PDSの正式審査、製品切替は含まない。
