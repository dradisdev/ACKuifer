"""Neighborhood lists in plain English, for emails and pages."""


def join_names(names) -> str:
    """"Town", "Town and Polpis", "Cisco, Town and Polpis"."""
    names = list(names)
    if len(names) <= 1:
        return "".join(names)
    return ", ".join(names[:-1]) + " and " + names[-1]
