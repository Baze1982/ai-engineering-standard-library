# IO-04 STREAM｜ローカルバイナリ転送

対象は同一プロセス、POSIX通常ファイル、バイナリ・FULL転送。ファイル全体をPythonメモリへ展開せず、受信側が処理した分だけ送信枠を戻す。SHA-256で版を特定する。利用者の認証・認可とファイルの寿命管理は呼出側が担う。

## 使い方

次の例は一時ディレクトリ内だけで完結する。実運用では承認済みの転送元と転送先、検証済みの期待版を引き渡す。

```python
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile
from streaming import FileStream

sample = b"12345678" * 1024
with TemporaryDirectory() as folder, TemporaryFile() as src:
    src.write(sample)
    src.flush()
    dest = Path(folder) / "new.bin"
    with FileStream(src, dest, rev=sha256(sample).hexdigest(),
                    chunk_size=1024, window=2, timeout=5,
                    max_payload_bytes=8192, max_result_bytes=8192) as tx:
        progress = tx.run(max_frames=3)
        assert progress["status"] == "PARTIAL" and not dest.exists()
        result = tx.run(progress["cursor"])
        assert result["status"] == "OK" and tx.peak_frames <= 2
    assert dest.read_bytes() == sample
```

## 振る舞いと保証の範囲

- 版は転送対象全体の小文字SHA-256。ファイルの先頭から末尾までを読み取る。入力の現在位置は変えない。元ファイルは転送前にflushしておき、終了まで変更・クローズしない。書込者との排他は呼出側が担う。
- フレーム番号は0起点。最終フレームだけ final が真となる。0バイトでも最終フレームを1件送る。バイナリのため両上限を入力全体のバイト数と照合し、超過時は読出し前に LIMIT_EXCEEDED。再開で上限をリセットしない。
- 未処理データ量の上限は window × chunk_size バイト。既定は1枠・65,536バイト。Pythonの管理情報、OSキャッシュ、出力用ディスクは別。転送元の読出しバイト数と未処理枠の最大値は bytes_read と peak_frames で取得できる。
- max_frames を明示した場合だけ中間状態を返す。coverage.range は確認済みの半開区間。cursor はセッションID、版、次の番号、バイト位置、処理済み部分のハッシュを含む。JSON化して同じ起動中のインスタンスに戻せる。別セッション、古い位置、版・内容の不一致を拒否する。プロセス再起動後の引継ぎには使えない。
- 取消は cancel() または cancelled コールバック（引数なしで真を返す）を使用する。処理中は次の確認点で CANCELLED。中断中は次の run かコンテキスト終了で一時ファイルを破棄する。timeout は作成時から中断中も含む秒数。deadline は同一実行環境の time.monotonic() に対する絶対秒。早い方を採用する。読出し・受信・公開前で確認し、超過時は TIMEOUT。ブロック中のOS呼出しを強制終了する保証はない。
- 検証対象はフレーム順序、長さ、終端、受信データのSHA-256、入力と一時ファイルの属性。公開前にfsyncを行い、一時ファイルをチャンク単位で全量再読出しして期待SHA-256と照合する。検査の追加読出し量は verified_bytes で取得できる。出力先は他者が操作しない信頼済みディレクトリに限定する。受信データを同一ディレクトリの非公開一時ファイルに書き、整合性確認とfsync後にハードリンクで新規公開する。既存ファイルは上書きしない。公開後の一時名の削除に失敗した場合は警告を返す。クラッシュ後の一時ファイル清掃やディレクトリの永続化は呼出環境の管理対象。
- 処理は単一所有者で実施し、並列runは行わない。異常終了時は原則として当該セッションを破棄する。公開後の取消や再実行を自動化しない。

## メモリ上の既存データ

stream_bytes(data, chunk_size=…, max_payload_bytes=…, max_result_bytes=…) は1枠のプル型イテレーターを返す。close() で打切り可能。bus.assemble で受信できる。入力と再構成後のbytesをメモリに保持するため、大容量ファイルには上記 FileStream を使う。実行確認は python -m unittest -v test_streaming。
