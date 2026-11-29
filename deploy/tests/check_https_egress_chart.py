"""Reject prefix-length-0 HTTPS egress CIDRs unless explicitly acknowledged."""
import json

import yaml

# Fail message must name both httpsEgressCidrs and the acknowledgement key.
FAIL_MESSAGE = (
    "networkPolicy.httpsEgressCidrs must not include a CIDR with prefix length 0 "
    "(for example 0.0.0.0/0 or ::/0) on the default OIDC path; restrict to your "
    "issuer's discovery/JWKS destinations, or set "
    "networkPolicy.unrestrictedHttpsEgressAccepted=true after explicit review"
)

# A5 fixtures: prefix length 0, any address, any zero-padding.
PREFIX_ZERO = [
    "0.0.0.0/0",
    "::/0",
    "::0/0",
    "0.0.0.0/00",
    "1.2.3.4/0",
    "0:0:0:0:0:0:0:0/0",
    "::/000",
    "000.0.0.0/0",
]

# /1 ranges must still render without the acknowledgement.
PREFIX_ONE = [
    "0.0.0.0/1",
    "128.0.0.0/1",
]


def _set_cidrs(cidrs, ack=False):
    extra = ["--set-json", "networkPolicy.httpsEgressCidrs=" + json.dumps(cidrs)]
    if ack:
        extra += ["--set", "networkPolicy.unrestrictedHttpsEgressAccepted=true"]
    return extra


def _policy_cidrs(docs):
    found = []
    for doc in docs:
        if not doc or doc.get("kind") != "NetworkPolicy":
            continue
        for rule in doc.get("spec", {}).get("egress", []):
            for peer in rule.get("to", []):
                cidr = (peer.get("ipBlock") or {}).get("cidr")
                if cidr:
                    found.append(cidr)
    return found


def check_https_egress_chart(run, external_args):
    for cidr in PREFIX_ZERO:
        run([*external_args, *_set_cidrs([cidr])], FAIL_MESSAGE)
        docs = [d for d in yaml.safe_load_all(run([*external_args, *_set_cidrs([cidr], ack=True)])) if d]
        assert cidr in _policy_cidrs(docs), f"acknowledged render missing {cidr}"

    for cidr in PREFIX_ONE:
        docs = [d for d in yaml.safe_load_all(run([*external_args, *_set_cidrs([cidr])])) if d]
        assert cidr in _policy_cidrs(docs), f"/1 render missing {cidr}"

    print(
        "PASS HTTPS egress prefix-zero: "
        f"{len(PREFIX_ZERO)} /0 variants rejected without acknowledgement and "
        f"rendered with it; {len(PREFIX_ONE)} /1 CIDRs render without acknowledgement"
    )
