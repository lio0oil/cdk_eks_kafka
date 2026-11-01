# EMR Serverless が spark-submit で起動する入口。ジョブの起動のたびに main が 1 回だけ動き、終わるとジョブも終わる。
# merge.py などのモジュールは --py-files で、staging_schema.json は --files で渡され、コマンドライン引数は
# Terraform の entryPointArguments から来る。
#
# このファイルのコードは driver（処理全体を指揮するプロセス）で動く。S3 の一覧取得と watermark の読み書きは
# driver が boto3 で直接行う。DataFrame の計算は、Spark が executor（データを分担して計算するプロセス）に配る。
#
# MERGE INTO は Iceberg の拡張が必要で、拡張・カタログの設定・jar はコードには書かず、spark-submit の
# パラメータ（Terraform の spark_submit_parameters）で渡す。--target の先頭の名前が、そのカタログ名になる。
# EMR Serverless 7.14.0 での jar の渡し方は、Terraform の変数の説明のとおり未確認。
import argparse
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
from botocore.client import BaseClient
from pyspark.sql import SparkSession

from incoming import DEFAULT_MARGIN_SECONDS, compute_cutoff, list_incoming, read_watermark, write_watermark
from merge import merge_files, new_run_id
from staging_schema import CONTRACT_PATH


def run(s3: BaseClient, bucket: str, now: datetime, margin_seconds: int, merge: Callable[[list[str]], None]) -> None:
    cutoff = compute_cutoff(now, margin_seconds)
    watermark = read_watermark(s3, bucket)
    files = list_incoming(s3, bucket, watermark, cutoff)
    if files:
        merge(files)
    # merge が失敗すると例外でここへ来ないので、失敗した実行は同じ watermark からやり直しになる。
    # 処理するファイルが 0 件でも watermark は進める。その分はもう閉じていて、進めないと
    # 次回も同じ空の範囲を調べ直すことになるため。
    last_closed_minute = cutoff - timedelta(minutes=1)
    write_watermark(s3, bucket, last_closed_minute if watermark is None else max(watermark, last_closed_minute))


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--staging-bucket", required=True)
    parser.add_argument("--target", required=True, help="Fully qualified Iceberg table, e.g. catalog.namespace.table")
    parser.add_argument("--margin-seconds", type=int, default=DEFAULT_MARGIN_SECONDS)
    parser.add_argument("--contract", default=str(CONTRACT_PATH), help="Path to staging_schema.json")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    args = parse_args(argv)
    # cutoff の計算、run_id、merged_at が同じ時刻を基準にするよう、時刻は 1 回だけ取る
    now = datetime.now(timezone.utc)
    # カタログや jar の設定は spark-submit のパラメータで渡されるので、ここでは設定済みのセッションを取るだけ
    spark = SparkSession.builder.getOrCreate()  # pyright: ignore[reportAttributeAccessIssue]
    run_id = new_run_id(now)

    # Spark を使う処理を関数に包んで run に渡す。run は Spark を知らずに済み、テストで差し替えられる
    def merge(paths: list[str]) -> None:
        merge_files(spark, args.target, paths, run_id, now, contract_path=Path(args.contract))

    run(boto3.client("s3"), args.staging_bucket, now, args.margin_seconds, merge)


if __name__ == "__main__":
    main()
