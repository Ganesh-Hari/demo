#!/usr/bin/env python3
"""
PySpark job: parse nested NDJSON tweets (the sample format provided),
compute per-day token counts, slope vs previous day, and output top-5 tokens per day.

Usage:
  spark-submit --master <MASTER_URL> trending.py --input /opt/data/sample.json --output /opt/output/top_trending.json
"""
import argparse
import json
import re
from datetime import datetime
from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window

# small stopword list (extend as needed)
STOPWORDS = set([
    'the','is','at','which','on','and','a','an','to','for','in','of','with','that','this','it','by','from',
    'ik','je','het','een','de','van','dat','niet'  # a few Dutch words common in sample
])


URL_RE = re.compile(r'https?://\S+|www\.\S+')
MENTION_RE = re.compile(r'@\w+')
PUNCT_RE = re.compile(r"[^\w#']+")

TWITTER_TS_FORMATS = [
    "%a, %d %b %Y %H:%M:%S %z",  # typical Twitter format with weekday
    "%Y-%m-%dT%H:%M:%S%z",       # ISO with timezone
    "%Y-%m-%dT%H:%M:%SZ",        # UTC Z
    "%Y-%m-%d %H:%M:%S"          # fallback
]

def parse_ts(ts_str):
    if not ts_str:
        return None
    ts_str = ts_str.strip()
    for fmt in TWITTER_TS_FORMATS:
        try:
            dt = datetime.strptime(ts_str, fmt)
            if dt.tzinfo:
                dt = dt.astimezone(datetime.timezone.utc).replace(tzinfo=None)
            return dt.date().isoformat()
        except Exception:
            continue
    # last ditch: try to parse out a numeric timestamp
    return None

def extract_text_and_day(obj):
    """
    Given a parsed JSON object (dict), try to extract text and day (yyyy-mm-dd).
    Returns (day, text) or (None, None) if not found.
    """
    # prefer twitter.* fields
    try:
        tw = obj.get('twitter') or {}
        inter = obj.get('interaction') or {}
        fb = obj.get('facebook') or {}
        # text candidates
        text = None
        if isinstance(tw, dict):
            text = tw.get('text') or text
            created = tw.get('created_at')
            if created:
                day = parse_ts(created)
                if text and day:
                    return day, text
        # fallback to interaction.content
        if isinstance(inter, dict):
            text = inter.get('content') or text
            created = inter.get('created_at')
            if created:
                day = parse_ts(created)
                if text and day:
                    return day, text
        # facebook message fallback
        if isinstance(fb, dict):
            text = fb.get('message') or text
            created = fb.get('created_time') or fb.get('created_at')
            if created:
                day = parse_ts(created)
                if text and day:
                    return day, text
        # some twitter objects use top-level 'created_at' (rare here)
        created = obj.get('created_at')
        if created and text:
            day = parse_ts(created)
            if day:
                return day, text
    except Exception:
        return None, None
    return None, None

def tokenize(text):
    if not text:
        return []
    # remove urls
    text = URL_RE.sub(' ', text)
    # remove mentions entirely (we don't count handles as tokens). If you want, keep them.
    text = MENTION_RE.sub(' ', text)
    text = text.lower()
    # replace punctuation (but keep #)
    text = PUNCT_RE.sub(' ', text)
    toks = [t.strip() for t in text.split() if t.strip()]
    # filter stopwords and single-char tokens
    toks = [t for t in toks if t not in STOPWORDS and len(t) > 1]
    return toks

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--input', required=True, help='NDJSON input file or folder')
    parser.add_argument('--output', required=True, help='JSON output folder')
    parser.add_argument('--prev-days', type=int, default=1, help='how many previous days to consider for slope (only 1 supported now)')
    args = parser.parse_args()

    spark = SparkSession.builder.appName('twitter-trending-nested').getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel('WARN')

    # Read as text (one JSON object per line), parse and extract (day, token) pairs
    lines = sc.textFile(args.input)

    def safe_parse(line):
        try:
            obj = json.loads(line)
        except Exception:
            return []
        day, text = extract_text_and_day(obj)
        if not day or not text:
            return []
        toks = tokenize(text)
        return [ (day, t) for t in toks ]

    pairs = lines.flatMap(lambda l: safe_parse(l))

    # Map to ((day, token), 1) and count
    counts = pairs.map(lambda dt: ((dt[0], dt[1]), 1)).reduceByKey(lambda a,b: a+b)
    # convert to rows
    rows = counts.map(lambda kv: (kv[0][0], kv[0][1], kv[1]))  # day, token, count
    schema = T.StructType([
        T.StructField('day', T.StringType(), False),
        T.StructField('token', T.StringType(), False),
        T.StructField('count', T.IntegerType(), False),
    ])
    df = spark.createDataFrame(rows, schema)

    # convert day->date for joins
    df = df.withColumn('day_date', F.to_date('day', 'yyyy-MM-dd'))

    # prepare prev-day counts
    prev_df = df.select(
        F.col('token').alias('token_p'),
        F.col('day_date').alias('day_p'),
        F.col('count').alias('count_p')
    )

    joined = df.join(prev_df, (df.token == prev_df.token_p) & (df.day_date == F.date_add(prev_df.day_p, args.prev_days)), how='left') \
        .select(
        df.day.alias('day'),
        df.day_date.alias('day_date'),
        df.token.alias('token'),
        df.count.alias('count_today'),
        F.coalesce(prev_df.count_p, F.lit(0)).alias('count_prev')
    )

    # slope = difference (today - prev)
    joined = joined.withColumn('slope', F.col('count_today') - F.col('count_prev'))

    # rank per day_date by slope desc then count_today desc
    w = Window.partitionBy('day_date').orderBy(F.desc('slope'), F.desc('count_today'))
    ranked = joined.withColumn('rank', F.row_number().over(w))

    top5 = ranked.filter(F.col('rank') <= 5).select('day', 'token', 'count_today', 'count_prev', 'slope', 'rank')

    # write output (coalesce to 1 file to make it easy to inspect)
    top5.coalesce(1).write.mode('overwrite').json(args.output)

    spark.stop()

if __name__ == '__main__':
    main()
