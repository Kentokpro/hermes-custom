#!/usr/bin/env python3
"""Local admin-only toggle for developer previews."""
import argparse,json,os
from pathlib import Path
p=Path("/var/lib/hermes_ext/telegram-bridge/developer_preview_topic.json")
a=argparse.ArgumentParser()
a.add_argument("mode",choices=["on","off","status"])
args=a.parse_args()
obj=json.loads(p.read_text())
if args.mode!="status":
 obj["preview_enabled"]=args.mode=="on"
 tmp=p.with_suffix(".tmp")
 tmp.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+"\n")
 tmp.chmod(0o600)
 os.replace(tmp,p)
print(json.dumps({"preview_enabled":obj["preview_enabled"],"topic_id":obj["topic_id"]}))
