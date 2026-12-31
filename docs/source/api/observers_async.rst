`watchdog.observers.async_api`
==============================

.. note::
    Native ``asyncio`` support is **experimental** in 7.2. The public API may
    evolve in future releases based on community feedback before being marked
    stable.

.. automodule:: watchdog.observers.async_api
    :synopsis: Asyncio observers, handlers, and stream iterators.

    Sinks
    -----
    .. autoclass:: AsyncEventSink
       :members:
       :show-inheritance:

    Handlers
    --------
    .. autoclass:: AsyncFileSystemEventHandler
       :members:
       :show-inheritance:

    Observers
    ---------
    .. autoclass:: AsyncObserver
       :members:
       :show-inheritance:

    Functions
    ---------
    .. autofunction:: awatch
