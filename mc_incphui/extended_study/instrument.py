"""Optional transport timing used by the mining servers."""
import json
import time
from mc_incphui.server import wire
from mc_incphui.stats_only.transport import StatisticsTransport


class TimedTransport(StatisticsTransport):
    def send(self, client, request, queries, full_queries):
        started = time.perf_counter()
        down = wire(request)
        decoded = json.loads(down)
        codec = time.perf_counter()-started
        started = time.perf_counter()
        reply = client.reply(decoded)
        self.m['client_reply_seconds'] = self.m.get('client_reply_seconds', 0.0)+time.perf_counter()-started
        started = time.perf_counter()
        encoded = wire(reply)
        response = json.loads(encoded)
        codec += time.perf_counter()-started
        self.m['query_codec_seconds'] = self.m.get('query_codec_seconds', 0.0)+codec
        self.m['bytes_down'] += len(down)
        self.m['messages_down'] += 1
        self.m['bytes_up'] += len(encoded)
        self.m['messages_up'] += 1
        self.m['client_queries'] += queries
        self.m['full_client_queries'] += full_queries
        self.m['delta_client_queries'] += queries-full_queries
        if (response.get('client') != client.client_id or response.get('request') != request['request']
                or any(response.get(k) != request[k] for k in ('version', 'start', 'end', 'order'))):
            raise ValueError('wrong reply identity/window')
        return response
