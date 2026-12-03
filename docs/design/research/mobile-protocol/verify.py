"""Validate the mobile protocol examples and compare a candidate's output frames."""

import argparse
import json
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource

HERE = Path(__file__).resolve().parent


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def check_mobile_page(page, requested_before=None):
    rows = page["messages"]
    ids = [row["messageId"] for row in rows]
    order = [(row["orderKey"], row["messageId"]) for row in rows]
    if len(set(ids)) != len(ids) or order != sorted(order):
        raise ValueError("history page must have unique messages in order")
    if page.get("hasMore") and (not ids or page.get("beforeMessageId") != ids[0]):
        raise ValueError("history continuation must equal the first message ID")
    if requested_before is not None and requested_before == page.get("beforeMessageId"):
        raise ValueError("older page did not advance")


def check_reply(wire, kind, result, params, capabilities):
    if wire == "mobile":
        if kind in ("LoadReply", "OlderReply"):
            check_mobile_page(result, params.get("beforeMessageId"))
        if kind == "LoadReply":
            if params.get("readAccess") and "historySource" not in result:
                raise ValueError("negotiated read access and history source are required")
            if "session_load_summary_v1" in capabilities and "session" not in result:
                raise ValueError("negotiated session summary missing")
            if "session" in result and result["session"]["id"] != params["sessionId"]:
                raise ValueError("load returned another session")
        if kind == "ListReply":
            merge = "catalog_merge_v1" in capabilities
            paged = "limit" in params or bool(params.get("cursor"))
            if (params or merge) and "hasMore" not in result:
                raise ValueError("paged or scoped list requires hasMore")
            if result.get("hasMore") and not (paged or merge):
                raise ValueError("unpaged list must return the complete collection")
        if kind in ("SendReply", "StatusReply"):
            if "input_accepted_v1" not in capabilities:
                raise ValueError("input receipts require input_accepted_v1")
            if result["state"] == "executionRejected" and "ios_execution_policy_v1" not in capabilities:
                raise ValueError("execution rejection requires ios_execution_policy_v1")
            if result["clientMessageId"] != params["clientMessageId"]:
                raise ValueError("receipt for another client message")
            target = params.get("target", {})
            if "sessionId" in target:
                if result["state"] == "created":
                    raise ValueError("created receipt for an existing target")
                if result["state"] in ("accepted", "executionRejected") and (result["sessionId"], result["branchId"]) != (
                    target["sessionId"], target["branchId"]
                ):
                    raise ValueError("receipt for another target")
        if kind == "SyncReply":
            if "history_resume_v1" not in capabilities:
                raise ValueError("history sync requires history_resume_v1")
            if result["kind"] == "delta":
                if params["checkpoint"] != result["baseCheckpoint"]:
                    raise ValueError("delta for another checkpoint")
                if "nextPage" in result and result["baseCheckpoint"] == result["checkpoint"]:
                    raise ValueError("intermediate delta did not advance")
        if kind == "UsageReply" and result["sessionId"] != params["sessionId"]:
            raise ValueError("usage returned another session")
        return
    if kind == "AttachReply" and result["sessionId"] != params["sessionId"]:
        raise ValueError("attached to a different session")
    if kind in ("HistoryReply", "DisplayReply", "MobileHistoryReply"):
        if "through" in params and params["through"] != result["through"]:
            raise ValueError("history cutoff changed")
        if params.get("transcript") and result["nextAfter"] != result["through"]:
            raise ValueError("invalid transcript nextAfter")
        if kind == "MobileHistoryReply" and "after" in params:
            after, next_after, through = params["after"], result["nextAfter"], result["through"]
            if (not after <= next_after <= through or result["done"] != (next_after == through)
                    or (not result["done"] and next_after == after) or "nextBefore" in result):
                raise ValueError("invalid forward mobile history progress")
            if any(event["sequence"] > next_after for event in result["items"]):
                raise ValueError("projected fact exceeds the batch end")
        events = result["events"] if kind == "HistoryReply" else result["items"]
        sequences = [event["sequence"] for event in events]
        if sequences != sorted(set(sequences)) or any(
            sequence > result["through"] or ("before" in params and sequence >= params["before"])
            or ("after" in params and sequence <= params["after"]) for sequence in sequences
        ):
            raise ValueError("events outside requested history window or out of order")
    if kind in ("SubmitReply", "LookupReply") and "event" in result:
        if result["event"]["data"].get("submission_id") != params["submissionId"]:
            raise ValueError("input receipt for another submission")


def verify(cases, schemas):
    count = 0
    for case in cases:
        pending = {}
        generation = {"mobile": 0, "appserver": 0}
        for step in case["steps"]:
            if "stored" in step:
                for row in step["stored"]["messages"]:
                    schemas["mobile"]["Message"].validate(row)
                check_mobile_page(step["stored"])
            for wire in step.get("reset", []):
                generation[wire] += 1
                pending = {key: value for key, value in pending.items() if key[0] != wire}
            for index, entry in enumerate(step["given"] + step["expect"]):
                wire = entry["wire"]
                kind = entry["schema"]
                frame = entry["frame"]
                try:
                    schemas[wire][kind].validate(frame)
                    count += 1
                    if "generation" in entry:
                        observed = entry["generation"]
                        if index >= len(step["given"]) or not 0 <= observed <= generation[wire]:
                            raise ValueError("invalid incoming connection generation")
                        if observed < generation[wire]:
                            continue
                    if "id" in frame:
                        key = wire, frame["id"]
                        if "method" in frame:
                            if key in pending:
                                raise ValueError("request ID already outstanding")
                            pending[key] = kind.removesuffix("Request") + "Reply", frame.get("params", {})
                        else:
                            wanted, params = pending.pop(key)
                            if kind not in (wanted, "ErrorReply"):
                                raise ValueError(f"request expects {wanted}, received {kind}")
                            if kind != "ErrorReply":
                                check_reply(wire, kind, frame["result"], params,
                                            case.get("mobileCapabilities", []))
                except Exception as exc:
                    raise ValueError(f'{case["case"]} / {step["when"]} / {wire}.{kind}: {exc}') from exc
    return count


def compare(cases, candidate):
    if {case["case"] for case in cases} != candidate.keys():
        raise ValueError("candidate case names differ from the fixture")
    for case in cases:
        name = case["case"]
        if len(candidate[name]) != len(case["steps"]):
            raise ValueError(f"{name}: step count differs")
        for index, step in enumerate(case["steps"]):
            frames = [{"wire": item["wire"], "frame": item["frame"]} for item in step["expect"]]
            observations = {key: step[key] for key in ("stored", "modelState") if key in step}
            expected = {"frames": frames, **observations} if observations else frames
            if json.dumps(candidate[name][index], sort_keys=True) != json.dumps(expected, sort_keys=True):
                raise ValueError(f"{name}, step {index + 1}: output differs")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--actual", type=Path, help="JSON object of outputs and observations by case and step")
    parser.add_argument("--actor", choices=("adapter", "phone"), default="adapter",
                        help="whose --actual observations to compare (default: adapter)")
    args = parser.parse_args()
    validators = {"mobile": {}, "appserver": {}}
    registry = Registry()
    formats = FormatChecker()
    for wire, file in (("mobile", "mobile"), ("mobile", "mobile-extensions"), ("appserver", "appserver")):
        schema = read(HERE / f"{file}.schema.json")
        Draft202012Validator.check_schema(schema)
        uri = schema.get("$id", f"urn:dim:research:{file}")
        registry = registry.with_resource(uri, Resource.from_contents(schema))
        for name in schema["$defs"]:
            if name in validators[wire]:
                raise ValueError(f"duplicate {wire} definition: {name}")
            validators[wire][name] = Draft202012Validator(
                {"$ref": f"{uri}#/$defs/{name}"}, registry=registry, format_checker=formats
            )
    samples = read(HERE / "mobile-extensions.cases.json")
    for sample in samples:
        if validators["mobile"][sample["shape"]].is_valid(sample["value"]) != sample["valid"]:
            raise ValueError(f'unexpected {sample["shape"]} validation result for {sample["value"]}')
    cases = read(HERE / "traces.json") + read(HERE / "mobile-extensions.traces.json")
    if len({case["case"] for case in cases}) != len(cases):
        raise ValueError("duplicate trace name")
    frames = verify(cases, validators)
    invalid = read(HERE / "invalid-frames.json")
    for sample in invalid:
        validator = validators[sample["wire"]][sample["schema"]]
        request = sample.get("request")
        if request:
            wire, kind, frame = sample["wire"], sample["schema"], sample["frame"]
            if (wire != request["wire"] or kind != request["schema"].removesuffix("Request") + "Reply"
                    or request["frame"]["id"] != frame["id"]):
                raise ValueError(f'{sample["case"]}: mismatched negative fixture')
            validators[wire][request["schema"]].validate(request["frame"])
            validator.validate(frame)
            try:
                check_reply(wire, kind, frame["result"], request["frame"].get("params", {}),
                            sample.get("mobileCapabilities", []))
            except ValueError:
                continue
            raise ValueError(f'{sample["case"]}: invalid exchange was accepted')
        if validator.is_valid(sample["frame"]):
            raise ValueError(f'{sample["case"]}: invalid sample was accepted')
    if args.actual:
        compare([case for case in cases if case.get("actor", "adapter") == args.actor], read(args.actual))
    print(f"{len(cases)} traces, {frames} frames verified, {len(invalid)} negative cases rejected, "
          f"{len(samples)} extension payload cases verified")


if __name__ == "__main__":
    main()
