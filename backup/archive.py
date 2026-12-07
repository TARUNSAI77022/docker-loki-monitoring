import datetime as dt
from email.message import EmailMessage
import gzip
import json
import os
import pathlib
import smtplib
import sys
import time
from zoneinfo import ZoneInfo
import boto3
import requests

TZ = ZoneInfo('Asia/Kolkata')
STATE = pathlib.Path('/state')
LIMIT = 5000

def ns(t):
    return int(t.timestamp()) * 1_000_000_000

def export_range(start, end, out):
    # Loki range end is exclusive. Split saturated windows rather than skip
    # entries sharing a timestamp. Fail if a single nanosecond is saturated.
    r = requests.get('http://loki:3100/loki/api/v1/query_range', params={
        'query': '{job="application"}', 'start': str(start), 'end': str(end),
        'limit': LIMIT, 'direction': 'forward'},
        auth=(os.environ['LOKI_USER'], os.environ['LOKI_PASSWORD']),
        timeout=120)
    r.raise_for_status()
    payload = r.json()
    if payload.get('status') != 'success' or payload['data']['resultType'] != 'streams':
        raise RuntimeError('Unexpected Loki response')
    streams = payload['data']['result']
    count = sum(len(s['values']) for s in streams)
    if count >= LIMIT:
        if end-start <= 1:
            raise RuntimeError('Too many entries at identical timestamp')
        mid = (start+end)//2
        return export_range(start, mid, out) + export_range(mid, end, out)
    for stream in streams:
        for value in stream['values']:
            out.write(json.dumps({'labels':stream['stream'], 'timestamp_ns':value[0], 'line':value[1], 'metadata':value[2:]}, ensure_ascii=False)+'\n')
    return count

def due_day():
    now = dt.datetime.now(TZ)
    return now.date()-dt.timedelta(days=1 if now.time() >= dt.time(0,30) else 2)

def archive(day):
    marker = STATE / (str(day)+'.done')
    if marker.exists():
        return
    start = dt.datetime.combine(day, dt.time(), TZ)
    end = start+dt.timedelta(days=1)
    path = STATE / 'archive.jsonl.gz'
    pending_marker = marker.with_suffix('.pending')
    count = 0
    try:
        with gzip.open(path,'wt',encoding='utf-8') as out:
            for hour in range(24):
                a = start+dt.timedelta(hours=hour)
                count += export_range(ns(a),ns(a+dt.timedelta(hours=1)),out)
        key = f"docker-logs/{os.environ['SERVER_NAME']}/{day}/logs.jsonl.gz"
        s3 = boto3.client('s3')
        s3.upload_file(str(path),os.environ['S3_BUCKET'],key,ExtraArgs={'ServerSideEncryption':'AES256','ContentType':'application/gzip','Metadata':{'entries':str(count)}})
        head = s3.head_object(Bucket=os.environ['S3_BUCKET'],Key=key)
        if head['ContentLength'] != path.stat().st_size:
            raise RuntimeError('S3 size verification failed')
        pending_marker.write_text(str(count), encoding='utf-8')
        pending_marker.replace(marker)
        print(f'Archived {day}: {count} entries to {key}',flush=True)
    finally:
        path.unlink(missing_ok=True)
        pending_marker.unlink(missing_ok=True)

def send_failure_email(day, exc, last_sent):
    to_addr = os.environ.get('ALERT_EMAIL_TO', '').strip()
    smtp_host = os.environ.get('SMTP_HOST', '').strip()
    if not to_addr or not smtp_host:
        return last_sent
    now = time.monotonic()
    if last_sent is not None and (now - last_sent) < 3600:
        return last_sent
    smtp_port = int(os.environ.get('SMTP_PORT') or 587)
    smtp_user = os.environ.get('SMTP_USER', '').strip()
    smtp_pass = os.environ.get('SMTP_PASSWORD', '')
    from_addr = os.environ.get('ALERT_EMAIL_FROM', '').strip() or smtp_user or 'loki-backup@localhost'
    msg = EmailMessage()
    msg['Subject'] = f"[Loki Backup FAILED] {os.environ.get('SERVER_NAME', 'unknown')} ({day})"
    msg['From'] = from_addr
    msg['To'] = to_addr
    msg.set_content(f"Daily Loki S3 backup failed for {day} on {os.environ.get('SERVER_NAME', 'unknown')}.\n\nError: {exc}\n")
    try:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=30) as client:
            if smtp_port != 25:
                client.starttls()
            if smtp_user:
                client.login(smtp_user, smtp_pass)
            client.send_message(msg)
        print(f'Sent failure alert email to {to_addr}', flush=True)
        return now
    except Exception as mail_exc:
        print(f'ALERT EMAIL FAILED: {mail_exc}', flush=True)
        return last_sent

if __name__ == '__main__':
    if len(sys.argv)>1 and sys.argv[1]=='health':
        # Allow a one-hour grace period after scheduled backup.
        day = (dt.datetime.now(TZ)-dt.timedelta(hours=1,minutes=30)).date()-dt.timedelta(days=1)
        sys.exit(0 if (STATE/(str(day)+'.done')).exists() else 1)
    last_alert = None
    while True:
        day = due_day()
        try:
            archive(day)
        except Exception as exc:
            print(f'BACKUP FAILED: {exc}',flush=True)
            last_alert = send_failure_email(day, exc, last_alert)
        time.sleep(300)
