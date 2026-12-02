"""Pointwise-delivery gateway.

Layers (kept deliberately separate):

* :mod:`gateway.commandlog`  - durable, monotonically sequenced command log
* :mod:`gateway.ackstore`    - **server-side persistent acknowledgments**
                               (exact bitmap backend and contiguous-cursor baseline)
* :mod:`gateway.stage`       - **in-connection staged acknowledgments**
                               (coalescing buffer, flushed durably in one batch)
* :mod:`gateway.client`      - **client reconnect capability**
                               (resume hello, local state, automatic reconnect)
* :mod:`gateway.server`      - TCP gateway wiring all of the above together
* :mod:`gateway.cost`        - replay planning + bitmap-vs-contiguous cost model

Wire protocol is newline-delimited JSON (see :mod:`gateway.protocol`).
"""

__version__ = "1.0.0"
