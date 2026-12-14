"""The only live operation here is returning the unchanged legacy object or None."""
from core.entry_opt_contract import POLICIES


def route_entry(active_policy, legacy, quality, capabilities):
    if active_policy not in POLICIES:
        raise ValueError('forbidden entry policy')
    if legacy is None:
        return None
    if active_policy == 'LEGACY':
        return legacy
    if not capabilities.get('authorized_live'):
        raise ValueError('live filtering requires explicit configuration')
    if (legacy.get('strategy_id') != 'r45' or not legacy.get('ready_to_emit')
            or legacy.get('setup_type') != 'double_bottom'):
        return None
    matches = [r for r in quality if r['model_id'] == active_policy]
    if len(matches) != 1:
        return None
    row = matches[0]
    if any(row.get(k) != legacy.get(k) for k in ('decision_id', 'candidate_id', 'decision_ms', 'input_cutoff_seq', 'run_epoch')):
        raise ValueError('filter result identity mismatch')
    fallback = (capabilities.get('allow_price_data_fallback') is True
                and active_policy == 'QUALITY_PRICE'
                and row['status'] == 'unknown'
                and row.get('reason') == 'price_evidence_unavailable'
                and row.get('data_fallback_eligible') is True)
    return legacy if row['status'] == 'selected' or fallback else None
