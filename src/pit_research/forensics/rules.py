from datetime import UTC, datetime
from typing import Literal

from pit_research.db.temporal import OPEN_ENDED_VALID_TO
from pit_research.phase2.contracts import ForensicRuleSpec

DEFAULT_RULE_VALID_FROM = datetime(2020, 1, 1, tzinfo=UTC)

US_FORENSIC_RULES: tuple[ForensicRuleSpec, ...] = (
    ForensicRuleSpec(
        rule_id="US_SEC_NT_LATE_FILING",
        rule_version="v1.0.0",
        market="US",
        category="LATE_FILING",
        severity="HIGH",
        description=(
            "Detects SEC Form NT 10-K/NT 10-Q late-filing notifications and 10-K/10-Q filings "
            "whose SEC acceptance date exceeds statutory reporting lag thresholds."
        ),
        parameters={
            "nt_forms": ["NT 10-K", "NT 10-K/A", "NT 10-Q", "NT 10-Q/A", "NT 20-F", "NT 20-F/A"],
            "lag_thresholds_days": {"10-K": 90, "10-Q": 45},
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    ForensicRuleSpec(
        rule_id="US_SEC_8K_RESTATEMENT_4_02",
        rule_version="v1.0.0",
        market="US",
        category="RESTATEMENT",
        severity="CRITICAL",
        description=(
            "Detects SEC Form 8-K Item 4.02 non-reliance/restatement disclosures and "
            "10-K/A or 10-Q/A restatement amendments."
        ),
        parameters={
            "item_codes": ["4.02"],
            "amendment_forms": ["10-K/A", "10-Q/A"],
            "restatement_keywords": [
                "restatement",
                "restate",
                "restated",
                "non-reliance",
                "nonreliance",
                "non reliance",
            ],
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    ForensicRuleSpec(
        rule_id="US_SEC_8K_AUDITOR_CHANGE_4_01",
        rule_version="v1.0.0",
        market="US",
        category="AUDITOR",
        severity="HIGH",
        description="Detects SEC Form 8-K Item 4.01 changes in registrant certifying accountant.",
        parameters={
            "item_codes": ["4.01"],
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    ForensicRuleSpec(
        rule_id="US_SEC_DELISTING_GOING_CONCERN",
        rule_version="v1.0.0",
        market="US",
        category="GOVERNANCE",
        severity="CRITICAL",
        description=(
            "Detects SEC Form 25/25-NSE delisting notices, Form 8-K Item 3.01 delisting/listing "
            "deficiency notices, and going-concern substantial doubt disclosures."
        ),
        parameters={
            "delisting_forms": ["25", "25/A", "25-NSE", "25-NSE/A"],
            "item_codes": ["3.01"],
            "going_concern_keywords": ["going concern", "substantial doubt"],
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    ForensicRuleSpec(
        rule_id="US_XBRL_BENEISH_ACCRUALS",
        rule_version="v1.0.0",
        market="US",
        category="ACCRUALS_XBRL",
        severity="HIGH",
        description=(
            "Detects elevated SEC XBRL CompanyFacts total accruals ((NetIncomeLoss - OCF) / AvgAssets > 0.10) "
            "and leverage or receivables jumps anchored strictly on each XBRL fact filed date."
        ),
        parameters={
            "accruals_threshold": 0.10,
            "leverage_jump_threshold": 0.15,
            "dsri_threshold": 1.465,
            "ar_assets_jump_threshold": 0.05,
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    ForensicRuleSpec(
        rule_id="US_FORM4_INSIDER_SELL_CLUSTER",
        rule_version="v1.0.0",
        market="US",
        category="INSIDER_PLEDGE",
        severity="MEDIUM",
        description=(
            "Detects Form 4 insider filing clusters with at least 3 Form 4 filings within a "
            "trailing 30-day window as of filing publication."
        ),
        parameters={
            "min_filings": 3,
            "window_days": 30,
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
)

IN_FORENSIC_RULES: tuple[ForensicRuleSpec, ...] = (
    ForensicRuleSpec(
        rule_id="IN_SEBI_PROMOTER_PLEDGE",
        rule_version="v1.0.0",
        market="IN",
        category="INSIDER_PLEDGE",
        severity="HIGH",
        description="Detects NSE/BSE promoter share pledge, encumbrance, or invocation disclosures.",
        parameters={
            "keywords": ["pledge", "encumbrance", "invocation of pledge", "sast"],
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    ForensicRuleSpec(
        rule_id="IN_SEBI_AUDITOR_RESIGNATION",
        rule_version="v1.0.0",
        market="IN",
        category="AUDITOR",
        severity="CRITICAL",
        description="Detects statutory auditor resignation or removal disclosures on NSE/BSE.",
        parameters={
            "keywords": ["resignation of auditor", "auditor resigned", "statutory auditor"],
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    ForensicRuleSpec(
        rule_id="IN_SEBI_RATING_DOWNGRADE_DISTRESS",
        rule_version="v1.0.0",
        market="IN",
        category="RATING_DISTRESS",
        severity="CRITICAL",
        description="Detects credit rating downgrade, default rating, or IBC/NCLT insolvency filings.",
        parameters={
            "keywords": ["rating downgrade", "credit rating", "default", "nclt", "insolvency", "cirp"],
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    ForensicRuleSpec(
        rule_id="IN_SEBI_LATE_FILING_DELAY",
        rule_version="v1.0.0",
        market="IN",
        category="LATE_FILING",
        severity="HIGH",
        description="Detects SEBI LODR Reg 33 financial result delays or non-submission notices.",
        parameters={
            "quarterly_lag_days": 45,
            "annual_lag_days": 60,
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    ForensicRuleSpec(
        rule_id="IN_SEBI_RESTATEMENT_QUALIFICATION",
        rule_version="v1.0.0",
        market="IN",
        category="RESTATEMENT",
        severity="CRITICAL",
        description="Detects qualified audit opinions, adverse remarks, or financial restatements.",
        parameters={
            "keywords": ["qualified opinion", "modified opinion", "restate", "restatement", "forensic audit"],
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
    ForensicRuleSpec(
        rule_id="IN_SEBI_GOVERNANCE_DEFAULT_RESIGNATION",
        rule_version="v1.0.0",
        market="IN",
        category="GOVERNANCE",
        severity="HIGH",
        description="Detects KMP/independent director resignations, SEBI adjudication, or trading suspension notices.",
        parameters={
            "keywords": ["independent director", "cfo resignation", "md resignation", "sebi order", "suspended"],
        },
        valid_from=DEFAULT_RULE_VALID_FROM,
        valid_to=OPEN_ENDED_VALID_TO,
    ),
)

ALL_DEFAULT_FORENSIC_RULES: tuple[ForensicRuleSpec, ...] = US_FORENSIC_RULES + IN_FORENSIC_RULES


def get_default_forensic_rules(
    market: Literal["US", "IN", "ALL"] | None = None,
) -> list[ForensicRuleSpec]:
    if market is None or market == "ALL":
        return list(ALL_DEFAULT_FORENSIC_RULES)
    return [rule for rule in ALL_DEFAULT_FORENSIC_RULES if rule.market in (market, "ALL")]
