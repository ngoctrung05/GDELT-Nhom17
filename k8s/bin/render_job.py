#!/usr/bin/env python3
"""Render a Kubernetes Job (JSON) for a Spark driver or an ingestion task.

Used by spark-job.sh / ingest-job.sh; stdlib only. Arguments are passed as
a JSON list, so app arguments with spaces ("15 minutes") survive intact.

  render_job.py --kind spark --name gold-1 --image IMG --target gke \
      --command '["/opt/gdelt/bin/submit.sh","streaming/window_aggregations.py"]' \
      --env SPARK_EXECUTORS=2 --env GOLD_ONLY=country
"""

import argparse
import json
import re


def mem_gi(value: str) -> float:
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([gGmM])", value.strip())
    if not m:
        raise SystemExit("bad memory value: " + value)
    n = float(m.group(1))
    return n if m.group(2).lower() == "g" else n / 1024


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--kind", choices=["spark", "plain"], required=True)
    ap.add_argument("--name", required=True)
    ap.add_argument("--namespace", required=True)
    ap.add_argument("--image", required=True)
    ap.add_argument("--target", choices=["k3d", "gke"], required=True)
    ap.add_argument("--command", required=True, help="JSON list")
    ap.add_argument("--env", action="append", default=[], help="KEY=VALUE")
    ap.add_argument("--backoff", type=int, default=0,
                    help="pod retries; >0 lets a killed driver restart and resume "
                         "from its checkpoint")
    ap.add_argument("--driver-memory", default="2g")
    args = ap.parse_args()

    labels = {"app": "gdelt-spark-driver" if args.kind == "spark" else "gdelt-task",
              "gdelt-job": args.name}
    env = [{"name": k, "value": v} for k, v in dict(e.split("=", 1) for e in args.env).items()]  # last one wins
    mounts, volumes = [], []
    pod_spec = {"restartPolicy": "Never"}

    if args.kind == "spark":
        heap = mem_gi(args.driver_memory)
        # heap + JVM/RocksDB native + python driver
        mem = "{}Mi".format(int((heap + 1.5) * 1024))
        resources = {"requests": {"cpu": "500m", "memory": mem}, "limits": {"memory": mem}}
        pod_spec["serviceAccountName"] = "spark"
        env += [
            {"name": "POD_IP", "valueFrom": {"fieldRef": {"fieldPath": "status.podIP"}}},
            {"name": "POD_NAMESPACE",
             "valueFrom": {"fieldRef": {"fieldPath": "metadata.namespace"}}},
            {"name": "SPARK_APP_NAME", "value": args.name},
            {"name": "SPARK_DRIVER_MEMORY", "value": args.driver_memory},
        ]
        # GKE: GCS credentials come from Workload Identity (KSA spark), and
        # checkpoints live on gs:// — nothing to mount.
        if args.target == "k3d":
            volumes.append({"name": "checkpoints",
                            "persistentVolumeClaim": {"claimName": "spark-checkpoints"}})
            mounts.append({"name": "checkpoints", "mountPath": "/opt/spark/checkpoints"})
    else:
        # Ingestion tasks (producer, replay, inventory): GCS access through
        # Workload Identity on GKE.
        pod_spec["serviceAccountName"] = "gdelt-ingest"
        resources = {"requests": {"cpu": "200m", "memory": "512Mi"},
                     "limits": {"memory": "1Gi"}}

    container = {
        "name": "main",
        "image": args.image,
        "imagePullPolicy": "IfNotPresent",
        "command": json.loads(args.command),
        "envFrom": [{"configMapRef": {"name": "gdelt-config"}},
                    {"secretRef": {"name": "gdelt-secrets"}}],
        "env": env,
        "resources": resources,
        "volumeMounts": mounts,
    }
    pod_spec.update({"containers": [container], "volumes": volumes})
    job = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": args.name, "namespace": args.namespace, "labels": labels},
        "spec": {
            "backoffLimit": args.backoff,
            "ttlSecondsAfterFinished": 3 * 24 * 3600,
            "template": {"metadata": {"labels": labels}, "spec": pod_spec},
        },
    }
    print(json.dumps(job, indent=1))


if __name__ == "__main__":
    main()
