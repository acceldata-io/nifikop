#!/usr/bin/env python3
"""Generate the demo flow definition.

ListS3 -> FetchS3Object -> PutS3Object, with every failure relationship routed to an output
port named `failure`. That port is what NifiBatchJob keys off: a FlowFile reaching it rolls the
whole session back and the run reports Failed rather than Succeeded.

Written as a generator rather than hand-edited JSON because the flow is emitted in several
variants for the demo (happy path, a deliberately failing one) and the UUIDs, bundle
coordinates and connection wiring must stay consistent across them.
"""
import json
import sys

NIFI_VERSION = "1.28.1"
AWS_BUNDLE = {"group": "org.apache.nifi", "artifact": "nifi-aws-nar", "version": NIFI_VERSION}

PG = "d1000000-0000-1000-0000-00000000000f"


def uid(n):
    return f"d1000000-0000-1000-0000-{n:012d}"


def processor(ident, name, ptype, props, bundle=AWS_BUNDLE, auto_terminate=None):
    return {
        "identifier": ident,
        "instanceIdentifier": ident,
        "name": name,
        "comments": "",
        "position": {"x": 0.0, "y": 0.0},
        "type": ptype,
        "bundle": bundle,
        "properties": props,
        "propertyDescriptors": {},
        "style": {},
        "schedulingPeriod": "0 sec",
        "schedulingStrategy": "TIMER_DRIVEN",
        "executionNode": "ALL",
        "penaltyDuration": "30 sec",
        "yieldDuration": "1 sec",
        "bulletinLevel": "WARN",
        "runDurationMillis": 0,
        "concurrentlySchedulableTaskCount": 1,
        "autoTerminatedRelationships": auto_terminate or [],
        "scheduledState": "ENABLED",
        "retryCount": 0,
        "retriedRelationships": [],
        "backoffMechanism": "PENALIZE_FLOWFILE",
        "maxBackoffPeriod": "10 mins",
        "componentType": "PROCESSOR",
        "groupIdentifier": PG,
    }


def port(ident, name, x):
    return {
        "identifier": ident,
        "instanceIdentifier": ident,
        "name": name,
        "comments": "",
        "position": {"x": x, "y": 600.0},
        "type": "OUTPUT_PORT",
        "concurrentlySchedulableTaskCount": 1,
        "scheduledState": "ENABLED",
        "allowRemoteAccess": False,
        "componentType": "OUTPUT_PORT",
        "groupIdentifier": PG,
    }


def endpoint(ident, cid, ctype, name):
    return {
        "id": cid,
        "type": ctype,
        "groupId": PG,
        "name": name,
        "comments": "",
        "instanceIdentifier": cid,
    }


def connection(ident, src, dst, rels):
    return {
        "identifier": ident,
        "instanceIdentifier": ident,
        "name": "",
        "source": src,
        "destination": dst,
        "selectedRelationships": rels,
        "backPressureObjectThreshold": 10000,
        "backPressureDataSizeThreshold": "1 GB",
        "flowFileExpiration": "0 sec",
        "prioritizers": [],
        "bends": [],
        "labelIndex": 0,
        "zIndex": 0,
        "loadBalanceStrategy": "DO_NOT_LOAD_BALANCE",
        "partitioningAttribute": "",
        "loadBalanceCompression": "DO_NOT_COMPRESS",
        "componentType": "CONNECTION",
        "groupIdentifier": PG,
    }


def build(path_style_prop=None, source_bucket="orders-raw", target_bucket="orders-processed"):
    """path_style_prop: the property name to use for path-style access, or None to omit.

    Which name (if any) NiFi 1.28.1 accepts is determined empirically -- the engine reports
    unsupported properties by name at validation time.
    """
    creds = {
        "Access Key": "#{s3_access_key}",
        "Secret Key": "#{s3_secret_key}",
        "Region": "us-east-1",
        "Endpoint Override URL": "#{s3_endpoint}",
    }
    if path_style_prop:
        creds[path_style_prop] = "true"

    list_s3 = processor(uid(101), "ListOrderFiles",
                        "org.apache.nifi.processors.aws.s3.ListS3",
                        {**creds, "Bucket": source_bucket})
    fetch = processor(uid(102), "FetchOrderFile",
                      "org.apache.nifi.processors.aws.s3.FetchS3Object",
                      {**creds, "Bucket": "${s3.bucket}", "Object Key": "${filename}"})
    put = processor(uid(103), "WriteProcessedOrder",
                    "org.apache.nifi.processors.aws.s3.PutS3Object",
                    {**creds, "Bucket": target_bucket, "Object Key": "processed-${filename}"})

    ok_port = port(uid(201), "success", 0.0)
    fail_port = port(uid(202), "failure", 600.0)

    p_list = endpoint(uid(101), uid(101), "PROCESSOR", "ListOrderFiles")
    p_fetch = endpoint(uid(102), uid(102), "PROCESSOR", "FetchOrderFile")
    p_put = endpoint(uid(103), uid(103), "PROCESSOR", "WriteProcessedOrder")
    e_ok = endpoint(uid(201), uid(201), "OUTPUT_PORT", "success")
    e_fail = endpoint(uid(202), uid(202), "OUTPUT_PORT", "failure")

    connections = [
        connection(uid(301), p_list, p_fetch, ["success"]),
        connection(uid(302), p_fetch, p_put, ["success"]),
        connection(uid(303), p_put, e_ok, ["success"]),
        # Every failure path lands on the failure port, so a partial batch rolls back whole.
        connection(uid(304), p_fetch, e_fail, ["failure"]),
        connection(uid(305), p_put, e_fail, ["failure"]),
    ]

    return {
        "flowContents": {
            "identifier": PG,
            "instanceIdentifier": PG,
            "name": "orders-batch",
            "comments": "Demo: copy every object from the raw bucket to the processed bucket.",
            "position": {"x": 0.0, "y": 0.0},
            "processGroups": [],
            "remoteProcessGroups": [],
            "processors": [list_s3, fetch, put],
            "inputPorts": [],
            "outputPorts": [ok_port, fail_port],
            "connections": connections,
            "labels": [],
            "funnels": [],
            "controllerServices": [],
            "variables": {},
            "parameterContextName": "S3Context",
            "defaultFlowFileExpiration": "0 sec",
            "defaultBackPressureObjectThreshold": 10000,
            "defaultBackPressureDataSizeThreshold": "1 GB",
            "flowFileConcurrency": "UNBOUNDED",
            "flowFileOutboundPolicy": "STREAM_WHEN_AVAILABLE",
            "componentType": "PROCESS_GROUP",
        },
        "externalControllerServices": {},
        # Declared, but values are supplied at run time by NifiBatchJob -- the sensitive ones
        # from a Kubernetes Secret, never from the flow definition itself.
        "parameterContexts": {
            "S3Context": {
                "identifier": uid(401),
                "instanceIdentifier": uid(401),
                "name": "S3Context",
                "description": "S3 connection settings, supplied per run",
                "parameters": [
                    {"name": "s3_access_key", "description": "", "sensitive": True, "provided": False, "value": None},
                    {"name": "s3_secret_key", "description": "", "sensitive": True, "provided": False, "value": None},
                    {"name": "s3_endpoint", "description": "", "sensitive": False, "provided": False, "value": None},
                ],
                "inheritedParameterContexts": [],
                "componentType": "PARAMETER_CONTEXT",
            }
        },
        "parameterProviders": {},
        "flowEncodingVersion": "1.0",
    }


if __name__ == "__main__":
    prop = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1] != "none" else None
    src = sys.argv[2] if len(sys.argv) > 2 else "orders-raw"
    dst = sys.argv[3] if len(sys.argv) > 3 else "orders-processed"
    json.dump(build(prop, src, dst), sys.stdout, indent=1)
