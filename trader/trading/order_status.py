"""Which order statuses mean an order is still WORKING - stated once.

``ACTIVE`` is ib_async's ``OrderStatus.ActiveStates`` written out: the
statuses under which the library keeps an order live. It includes the two a
hand-written list of five tends to forget:

* ``ValidationError`` - not a failure. ib_async puts it on a LIVE order when
  a warning arrives for it (2109 on every MKT / STP order, the 399 "held
  until the venue opens" notice); the order goes on working.
* ``ApiUpdate``.

``Disconnected`` is NOT in it. That status says this process lost its socket
while the order was live - nobody here knows whether the order still works -
and each reader decides what to take it for (the book counts it as open; the
executor's readers do not count it as working).

A literal, on purpose: ``tests/test_order_status_tables.py`` scans the source
for every hand-written list of status words and holds each to the installed
ib_async, so a status the library adds, moves or drops fails there by name.
Owner decision 74 (2026-12-13): the executor's lists of working statuses are
this set.
"""

ACTIVE: frozenset[str] = frozenset({'PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel',
                                    'ValidationError', 'ApiUpdate'})
