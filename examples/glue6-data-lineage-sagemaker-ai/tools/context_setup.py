# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0

import json, os, subprocess, sys, time, urllib.request
def send(ev, ctx, ok, data=None, reason="", pid=None):
    b = json.dumps({"Status": "SUCCESS" if ok else "FAILED", "Reason": reason[:250] or ctx.log_stream_name,
                    "PhysicalResourceId": pid or ev.get("PhysicalResourceId") or "context", "StackId": ev["StackId"],
                    "RequestId": ev["RequestId"], "LogicalResourceId": ev["LogicalResourceId"], "Data": data or {}}).encode()
    urllib.request.urlopen(urllib.request.Request(ev["ResponseURL"], data=b, method="PUT",
                           headers={"Content-Type": "", "Content-Length": str(len(b))}), timeout=30)
def sdk():
    # The boto3 in the Lambda runtime predates AWS Context; install the current release.
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--no-cache-dir", "-t", "/tmp/py", "boto3"], check=True)
    sys.path.insert(0, "/tmp/py")
    import boto3
    return boto3
def wait(fn, done, tries=60):
    for _ in range(tries):
        try:
            if done(fn()): return
        except Exception as e:
            if "NotFound" in type(e).__name__ and done(None): return
        time.sleep(10)
def handler(ev, ctx):
    p, pid = ev["ResourceProperties"], ev.get("PhysicalResourceId")
    try:
        b3 = sdk(); cx, gl = b3.client("context"), b3.client("glue")
        if ev["RequestType"] == "Create":
            gl.put_data_catalog_export_configuration(Lineage={"S3TablesExport": "ENABLED"},
                S3TablesConfiguration={"EncryptionConfiguration": {"SseAlgorithm": "AES256"}})
            sel = [{"path": [{"level": "glueService", "id": "GLUE"}, {"level": "glueDatabase", "id": d}]} for d in p["Databases"]]
            sel.append({"path": [{"level": "glueService", "id": "SAGEMAKER_AI"}]})
            c = cx.create_connection(name=p["Name"], dataSource={"type": "GLUE_DATA_CATALOG", "location": {"arn": p["CatalogArn"]}},
                                     scope={"selectors": sel}, ingestionConfig={"roleArn": p["IngestionRoleArn"]})
            a = cx.create_agent_context(name=p["Name"], description=p["Description"], connectionMappings=[{
                "connectionId": c["id"], "type": "GLUE_DATA_CATALOG", "ontologyMappings": [{"ontologyId": p["OntologyArn"]}]}])
            wait(lambda: cx.get_agent_context(agentContextId=a["id"])["status"], lambda s: s == "ACTIVE")
            g = cx.get_agent_context(agentContextId=a["id"])
            send(ev, ctx, True, {"AgentContextId": a["id"], "ConnectionId": c["id"], "McpServerUrl": g.get("mcpServerUrl", "")},
                 pid=a["id"] + "|" + c["id"])
        elif ev["RequestType"] == "Delete" and "|" in (pid or ""):
            ac, cn = pid.split("|")
            try: cx.delete_agent_context(agentContextId=ac)
            except Exception as e: print(e)
            wait(lambda: cx.get_agent_context(agentContextId=ac), lambda s: s is None, 30)
            try: cx.delete_connection(connectionId=cn)
            except Exception as e: print(e)
            try: gl.put_data_catalog_export_configuration(Lineage={"S3TablesExport": "DISABLED"})
            except Exception as e: print(e)
            send(ev, ctx, True)
        else:
            send(ev, ctx, True)
    except Exception as e:
        print(e)
        send(ev, ctx, ev["RequestType"] == "Delete", reason=str(e))
