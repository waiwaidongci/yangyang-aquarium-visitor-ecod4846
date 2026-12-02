"""Handoff criterion for 水族展厅互动讲解站流程复看."""


RULE = {"metric": 'holdout_rank_stability', "operator": '>=', "threshold": 0.72,
        "success_action": 'release_station_flow_walkthroughs', "fallback_action": 'collect_more_station_tallies'}


def handoff(result):
    value = result["metrics"][RULE["metric"]]
    eligible = value >= RULE["threshold"]
    return {
        **RULE, "observed": value, "eligible": eligible,
        "action": RULE["success_action"] if eligible else RULE["fallback_action"],
        "review_ids": [row["id"] for row in result["records"] if row["review"]],
    }
