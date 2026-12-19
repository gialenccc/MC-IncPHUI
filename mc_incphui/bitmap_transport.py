"""Compute client recipients from per-item occurrence masks."""

from mc_incphui.exchange.catalog import BUNDLE_PROTOCOL
from mc_incphui.server import PatternEntry
from mc_incphui.stats_only.transport import StatisticsTransport


class BitmapTransport(StatisticsTransport):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.item_masks = {scope: {} for scope in self.aggs}
        self.scope_memberships = {}

    def recipients(self, pattern, scope):
        masks = self.item_masks[scope]
        memberships = self.scope_memberships.get(scope)
        if memberships is None:
            if scope == "full":
                catalog_sets = [self.catalogs[client.client_id]["items"] for client in self.clients]
            else:
                catalog_sets = [self.flags[client.client_id][scope] for client in self.clients]
            memberships = tuple((1 << offset, items) for offset, items in enumerate(catalog_sets))
            self.scope_memberships[scope] = memberships
        selected = self.aggs[scope].expected
        for item in pattern:
            item_mask = masks.get(item)
            if item_mask is None:
                item_mask = 0
                for bit, items in memberships:
                    if item in items:
                        item_mask |= bit
                masks[item] = item_mask
            selected &= item_mask
            if not selected:
                break
        return selected

    def fetch_many(self, groups):
        records = {scope: {} for scope in groups}
        if not any(groups.values()):
            return records

        destinations = {scope: [[] for _ in self.clients] for scope in groups}
        for scope, patterns in groups.items():
            expected = self.aggs[scope].expected
            route = self.full_routing if scope == "full" else self.routing
            zero_count = 0
            for pattern in patterns:
                selected = self.recipients(pattern, scope) if route else expected
                # Only catalog-proven zeros are marked received. Actual replies
                # still pass through Aggregator.add and its validation.
                records[scope][pattern] = PatternEntry(received=expected ^ selected)
                zero_count += len(self.clients)
                while selected:
                    bit = selected & -selected
                    destinations[scope][bit.bit_length() - 1].append(pattern)
                    selected ^= bit
                    zero_count -= 1
            key = "routed_full_zeros" if scope == "full" else "routed_zero_contributions"
            self.m[key] += zero_count

        for offset, client in enumerate(self.clients):
            local = {scope: recipients[offset] for scope, recipients in destinations.items()}
            if not any(local.values()):
                continue
            if self.bundle and self.hellos[client.client_id].get("bundle_protocol") == BUNDLE_PROTOCOL:
                units = [("full", pattern) for pattern in local["full"]]
                added, deleted = set(local["added"]), set(local["deleted"])
                for pattern in dict.fromkeys(local["added"] + local["deleted"]):
                    if pattern in added:
                        units.append(("added", pattern))
                    if pattern in deleted:
                        units.append(("deleted", pattern))
                for start in range(0, len(units), self.size):
                    self.bundle_packet(client, units[start:start + self.size], records)
            else:
                for scope, patterns in local.items():
                    for start in range(0, len(patterns), self.size):
                        self.single_packet(client, scope, patterns[start:start + self.size], records)

        for scope, entries in records.items():
            for entry in entries.values():
                self.aggs[scope].complete(entry)
        return records
