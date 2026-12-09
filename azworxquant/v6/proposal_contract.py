"""Provider wire contract for selecting a candidate from verified development evidence."""

import json
import re

CONTRACT_VERSION = "candidate-selection-v1"
MAX_REASONING_CHARS = 160
MAX_REASONING_WORDS = 30
RULES = {
    "candidate_id": "String key from candidate_grid.",
    "evidence_ids": "Nonempty array of unique string keys from evidence.",
    "reasoning": (
        f"Printable research explanation, 1–{MAX_REASONING_WORDS} words and "
        f"1–{MAX_REASONING_CHARS} characters. Explain why the cited evidence supports testing "
        "this candidate. No URLs, backticks, angle brackets, or code."
    ),
}
FIELDS = frozenset(RULES)
FORBIDDEN_NARRATIVE = re.compile(
    r"https?://|[`<>]|\b(import|exec|eval|select|insert|drop|subprocess)\s*[(;]", re.I,
)


class ProposalViolation(ValueError):
    def __init__(self, field, issue):
        super().__init__("response_invalid_schema")
        self.diagnostic = {"field": field, "issue": issue}


def proposal_prompt(scope):
    example = {
        "candidate_id": next(iter(scope["candidate_grid"])),
        "evidence_ids": [next(iter(scope["evidence"]))],
        "reasoning": "The cited development evidence motivates testing whether this window changes entry timing.",
    }
    rules = " ".join(f"{key}: {rule}" for key, rule in RULES.items())
    return (
        f"Return one JSON object with exactly these required fields. {rules} "
        "Choose independently from the supplied candidates. Format example: "
        + json.dumps(example, separators=(",", ":"))
    )


def candidate_grid(candidates):
    return {f"c{index}": parameters for index, parameters in enumerate(candidates, 1)}


def evidence_ids(refs):
    return {f"e{index}": reference for index, reference in enumerate(refs, 1)}


def validate_selection(value, grid, evidence):
    if not isinstance(value, dict):
        raise ProposalViolation("proposal", "invalid_type")
    for field in RULES:
        if field not in value:
            raise ProposalViolation(field, "missing_field")
    if value.keys() - FIELDS:
        raise ProposalViolation("proposal", "unexpected_field")

    candidate = value["candidate_id"]
    if not isinstance(candidate, str):
        raise ProposalViolation("candidate_id", "invalid_type")
    if candidate not in grid:
        raise ProposalViolation("candidate_id", "invalid_candidate")

    refs = value["evidence_ids"]
    if not isinstance(refs, list) or any(not isinstance(ref, str) for ref in refs):
        raise ProposalViolation("evidence_ids", "invalid_type")
    if not refs:
        raise ProposalViolation("evidence_ids", "empty_list")
    if any(ref not in evidence for ref in refs):
        raise ProposalViolation("evidence_ids", "unknown_reference")
    if len(set(refs)) != len(refs):
        raise ProposalViolation("evidence_ids", "duplicate_reference")

    reasoning = value["reasoning"]
    if not isinstance(reasoning, str):
        raise ProposalViolation("reasoning", "invalid_type")
    if not 1 <= len(reasoning.split()) <= MAX_REASONING_WORDS or len(reasoning) > MAX_REASONING_CHARS:
        raise ProposalViolation("reasoning", "invalid_length")
    if not reasoning.isprintable():
        raise ProposalViolation("reasoning", "non_printable")
    if FORBIDDEN_NARRATIVE.search(reasoning):
        raise ProposalViolation("reasoning", "disallowed_content")
    return value
