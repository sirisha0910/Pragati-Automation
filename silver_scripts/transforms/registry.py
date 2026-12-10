"""Explicit department registry for the mapped Silver tables."""
from silver_scripts.transforms import finance, inventory, procurement


_DEPARTMENTS = {
    **{name: "finance" for name in finance.TABLES},
    **{name: "inventory" for name in inventory.TABLES},
    **{name: "procurement" for name in procurement.TABLES},
}


def department_for(target_table):
    try:
        return _DEPARTMENTS[target_table]
    except KeyError as exc:
        raise ValueError(f"No Silver department registered for {target_table}") from exc
