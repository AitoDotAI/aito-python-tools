Changelog
=========

Unreleased
----------

- ``aito start`` takes a licence and a memory size for a customer install, given once and
  remembered in the profile: ``--license-file FILE`` or ``--license-token -`` (asks for it
  without echo; a literal token warns that it lands in the process list and shell history),
  ``--license-key -`` for an ONLINE licence key (``ak_live_...``, passed to the server as
  ``AITO_LICENSE_KEY`` and validated by it against Aito's licence validator, which needs outbound HTTPS;
  ``--license-api URL`` names another validator, https or this machine only, and is always shown),
  ``--no-license`` to drop either, and ``--memory 6g`` (the engine's ``JVM_XMX``; the image default
  is 2g; at least 1g, and at most 75% of the memory Docker has). Later starts, ``aito upgrade``
  and ``aito keys --rotate`` reuse them, and a changed one recreates the container. The licence
  is kept in an owner-only file and copied into the container at ``/run/secrets/aito-license``,
  owned by the server's user, so it works whatever uid runs Docker (rootless Docker and Podman
  included); it is never an environment variable and never printed. A licence the server does
  not accept fails the start with the server's reason, before the server is reported up.
  ``aito status`` shows the memory and the licence state with its reason (or the free per-table
  cap), and NOT READY when a configured licence is not in force. Going back to 1.3.0 keeps the
  running server as it is, but 1.3.0's ``aito upgrade`` or ``aito keys --rotate`` recreates it
  without the licence and memory (the free caps and 2g) until a newer aitoai starts it again.

- ``docs/client-resilience.md``: a v2 batch is atomic on a single-node server, measured under
  SIGKILL and client timeouts at 1,000 rows and under SIGKILL at the 10 MB request limit
  (163,770 rows). The engine commits a batch in one step, so sizes in between are expected to
  behave the same, and the resume recipe no longer allows for a partly landed batch. A timed-out batch can still land after the client gave up, so after an ``'unknown'``
  outcome the recipe is now only an upsert into a keyed collection; the count-the-table path is
  gone.

- ``aito start`` and ``aito upgrade`` run engine v2.13.3 (was v2.11.2 in 1.3.0), pinned by its
  multi-arch digest. CI runs the SDK and CLI tests against v2.13.3 and v2.11.2.
- The v1 ``AitoClient`` gives up on a request after 300 s by default (``timeout=300.0``), as the
  async requests already did; before, a server that accepted the connection and never answered
  blocked the caller forever. **A sync v1 request that takes longer than 300 s now raises a
  ``RequestError`` where it used to succeed**, for example a heavy ``_evaluate`` sent directly
  rather than as a job. Use the job form, a larger ``timeout``, or ``AitoClient(...,
  timeout=None)`` for no limit, as before.
- ``AitoClientV2`` retries a transient failure by default: ``retries=2``, ``backoff=0.5``
  (opt-in in 1.3.0). The same requests as before are repeated, and only those: GETs, the
  queries, ``optimize`` and an upsert batch (``on_conflict='update'`` or ``'ignore'``). A plain
  batch insert, a delete, a schema write, ``_modify``, an env or a job submission is still never
  retried. A read timeout isn't retried by default (``retry_read_timeouts=True`` opts in): a
  busy server would get the same work again. ``retries=0`` restores the 1.3.0 behaviour.
- v1 ``api.upload_entries(..., raise_on_failure=True)`` stops at the first failed batch with an
  ``UploadEntriesError`` carrying ``rows_uploaded`` (resume from ``entries[rows_uploaded:]``)
  and ``failed_range``, without sending the rest or optimizing. The default is unchanged: the
  upload goes on past a failed batch. An upload that finished with some batches failed now
  ends with an ERROR naming their row ranges, where it logged INFO.
- A v2 upload stays under the engine's 10,000,000-byte request-body limit, where a big one
  used to fail with a 413, or with a broken pipe through a proxy. ``upload_entries`` splits a
  batch by its size as well as ``batch_size``, aiming each request at 9 MB, and the error of a
  failed batch still says how far the upload got. A single row over the limit raises
  ``AitoV2Error`` (code ``payload_too_large``) before anything is sent. ``upload_csv`` sends a
  CSV over the limit through the client path (``via='auto'``), or refuses it before sending
  (``via='server'``). A dropped connection on a body over the limit now says so.
- MCP ``upload_rows`` stays one all-or-nothing request, since an agent retries a failed call
  whole. A call over the 10,000,000-byte limit is refused before sending, naming the limit,
  where it used to fail at the engine. It takes a new ``on_conflict`` (``'update'``,
  ``'ignore'`` or ``'error'``). An upsert into a table with a primary key over the limit is sent
  in parts, since resending it can't duplicate rows.

1.3.0
-----

- Every v2 query method takes a per-call ``timeout=``: ``search``, ``predict``, ``recommend``,
  ``relate``, ``match``, ``estimate`` and ``aggregate`` now too, as ``query``, ``evaluate`` and
  ``batch`` did. Left out, the client's timeout applies, as before.
- A v2 ``upload_entries`` that fails at a batch raises the same ``AitoV2Error``, which now also
  carries ``batches_landed``, ``rows_landed``, ``failed_batch`` and ``failed_batch_outcome``
  (``'refused'`` after a 4xx, when ``rows_landed`` is exact; ``'unknown'`` after a 5xx, a reset
  or a timeout, when the failed batch may have landed and ``rows_landed`` is a lower bound).
  ``docs/client-resilience.md`` has the recipe for resuming.
- ``AitoClientV2.create_collection(..., primary_key='id')`` (or a list of columns) creates a
  collection with a key, and ``upload_entries(..., on_conflict='update' | 'ignore' | 'error')``
  says what a row whose key is already stored does. An upsert (``update`` or ``ignore``) lands
  once however often it is sent, so resending a failed upload is safe, and the opt-in
  ``retries`` repeat it. A plain batch is still never retried.
- ``AitoClientV2(retries=n, backoff=s)``: opt-in retries for a transient failure (a 502, 503 or
  504, a dropped connection, a timeout), only for requests that change nothing: GETs, the
  queries and ``optimize``. Never a write: a batch insert into a table without a key stores
  its rows twice when it is sent twice. Off
  by default, so nothing changes unless you set it. ``docs/client-resilience.md`` covers what
  each client does on each failure, and when an upload is safe to resend.
- A file upload to a self-hosted Aito works: ``aito database upload-file``, ``quick-add-table``
  and ``api.upload_file`` / ``quick_add_table`` failed there with a bare 500, because the file
  upload goes through S3 and a self-hosted engine has none. When the engine refuses it
  (``file_upload.unavailable``, or the bare 500 from an engine off Aito's own cloud), the rows are
  sent through ``/batch`` instead, with one warning that names the engine's status and no error
  logged. A 500 on Aito's cloud is still raised, and logged as an error.
- The SDK guide and ``AitoClientV2.relate`` document that a v2 relate hit's ``related`` is
  bare (``{'vendor': 'Elenia Oy'}``), where v1 wrapped the value in ``$has``: a v1 parser finds
  no rows, without an error.
- ``AitoV2Error.is_retryable``: whether repeating the same request later is safe and can
  succeed (409 ``write.contention`` and 429; not a job's stored result, not a 503). For a caller
  that turns the client's retries off or runs out of them. The README has a new "Errors and
  retries" section.
- ``aito-mcp`` reports its own version in the MCP handshake (it reported an empty one on mcp 2.x,
  and the mcp package's version on 1.x).
- The v2 client retries a request the server turned away with 429 (admission control: busy now,
  come back after ``Retry-After``). Up to 3 retries by default (``rate_limit_retries=...``; 0 turns
  it off), each after ``Retry-After`` plus jitter, and at most 60 s of waiting in all for one
  request: a longer ``Retry-After`` is raised at once, and the error names 429 and the wait. This
  covers queries and job submissions alike.
- ``Retry-After`` given as an HTTP date is honoured, for 429 and ``write.contention`` alike (it
  used to count as 1 s).
- A job's status or result (``GET .../jobs/{id}``, ``.../jobs/{id}/result``) is no longer retried
  on ``write.contention``, by either client: the job's stored result does not change, so fetching
  it again only delayed the error. The v2 error now says to pause the writers and submit the job
  again.
- A server's reason for refusing a request reaches the user. The engine now refuses with a 400
  (v2: 501) what it used to answer 200 with the filter silently dropped: a condition it cannot
  apply under ``$not``/``$or``/``$and``, and an operator in a v1 ``_estimate`` ``where``.

  - The v1 async path (``async_request``, ``batch_requests``) carries the body's message in the
    error; it carried only the status line ("Bad Request").
  - The CLI prints a v2 error and its message; it exited with status 2 and printed nothing.
  - An empty API key is refused before any request, saying how to set it. A key the server
    refuses (401) when the client starts says so, gives the server's message and how to set the
    key; on v1 it was the catch-all "please check your credentials", which now also gives the
    cause of any other failure.
  - Code that matches on these errors may need a change. ``AitoClientV2`` now refuses a blank key
    when it is built, even with ``check_credentials=False``: it raises ``NoCredentialsError``, a
    ``ValueError``. ``AitoClient`` refuses one only when it checks the credentials. The v1 message
    for a refused key no longer contains "check your credentials".

1.2.1
-----

- ``aito-mcp`` with no instance configured starts anyway, and every tool answers with the ways in
  (``aito start``, ``AITO_URL``/``AITO_API_KEY`` or a profile, or aito.ai), so an agent can tell the
  user instead of seeing a server that failed to start. There is no automatic shared sandbox.
- ``upload_rows`` and the skill state the free-mode cap of a local ``aito start`` instance (10,000 rows
  per table, 50,000 in total), so an agent does not route a large job there.
- ``aito configure`` reads the API key without echoing it.
- No invalid-escape warning from ``aito.utils._credentials_file_utils`` on Python 3.12+.

- ``aito-mcp`` answers read better, from dogfooding on a production instance:

  - ``$why`` leaves out factors with a lift of exactly 1 (they changed nothing), and by default only
    the top hit carries it (an explicit ``select`` with ``$why`` keeps it on every hit);
  - ``evaluate`` leads with a summary: accuracy against always guessing the most common value, the
    calibration error, the number of held-out rows and the time per prediction, then the full metrics;
  - ``relate`` returns each related value with its lift and the counts behind it, and flags a lift
    resting on fewer than 10 rows as ``small_sample``;
  - ``raw: true`` on ``evaluate`` and ``relate`` returns the engine's response unchanged;
  - the instructions, ``search``, ``query``, ``evaluate`` and the skill say to prefer aggregate
    answers on personal data, since every fetched row enters the conversation.

- The v1 and v2 clients retry a write the server answered with 409 ``write.contention``
  (aito-core #1619): it lost to concurrent writes on the same table and committed nothing, so it is
  safe to repeat. Up to 3 retries by default (``write_contention_retries=...`` on either client; 0
  turns it off), each after the ``Retry-After`` floor plus exponential full jitter. v1 retries in
  ``request`` and ``async_request``. Keyed on the code: other 409s are raised at once, as before.
  Needs an engine newer than v2.11.4; older engines answer this condition with a 500, which is not
  retried.

1.2.0
-----

``aito start`` runs engine **v2.11.2**, a multi-arch image: native on Apple Silicon and arm64 Linux
(1.1.0 pinned v2.11.1, amd64 only, which those hosts ran under emulation). ``aito upgrade`` moves an
existing local server to it, keeping its keys and data.

SDK
^^^

- ``aito-mcp`` (``pip install 'aitoai[mcp]'``, Python 3.10+): an MCP server over the v2 API for AI
  assistants and coding agents. Ten tools (predict, recommend, relate, match, search, query, evaluate,
  get_schema, put_schema, upload_rows), each saying when to use it and when not. Inference results
  carry ``$p`` and a flattened ``$why``. Writes are refused unless ``AITO_MCP_ALLOW_WRITES=1``.
- ``claude-plugin/``: a Claude Code plugin with that server and the skill ``add-predictive-feature``.
- ``Client.upload_csv(name, source)``: a CSV file into a v2 collection in one call. A new collection
  gets the engine's CSV typing, with free text as ``Text``: the engine imports the file itself where it
  supports ``text/csv`` (aito-core #1535), and older engines get the same rules applied in the SDK. An
  append converts cells to the declared types and names a bad cell's row and column before anything
  is sent. ``aito._csv_types.infer_csv`` shows the types without uploading. Standard library only.
- The v1 ``upload-file`` warns when a String column receives free text, which it would treat as an
  exact-match category.

Local server
^^^^^^^^^^^^

- A local copy of the pinned image built for another CPU (pulled with ``--platform`` on the same
  machine) no longer shadows the multi-arch image: ``aito start`` and ``aito upgrade`` replace it with
  the host's variant instead of failing with "exec format error".

From the fresh-eyes first-hour rerun of ``aito start``:

- The README has a "Run Aito locally" section, and with the ``[cli]`` extra installed ``aito -h`` and
  ``aito list`` name the local server commands.
- The port-conflict hint keeps ``--profile``. Following it no longer restarts the ``local`` server on
  another port. A new profile other than ``local`` starts on the first free port after 9005.
- Messages name the cause:
  - ``aito status`` on a stopped server says to run ``aito start``;
  - a port held by another profile's server says so;
  - the printed curl line works on its own;
  - a refused connection to ``127.0.0.1`` hints ``aito status``;
  - an installed module that fails to import is no longer reported as "not installed".

1.1.0
-----

The ``aito`` command-line tool can use the **v2 API**, as an opt-in. Nothing changes for
existing scripts: the CLI still uses v1 unless told otherwise, and will until 2.0.

CLI
^^^

- ``--api-version {v1,v2}`` on every database command, or ``AITO_API_VERSION`` in the
  environment. On v2, tables are created as v2 collections (a v1 table schema file works as
  it is), files and SQL results are uploaded as JSON rows, and a query command posts its body
  unchanged to the matching ``/api/v2/_<endpoint>``.
- ``--env <name>`` selects a v2 environment of the database (v2 only).
- On v2, ``copy-table`` copies the rows as well as the schema, as it does on v1: the engine's
  v2 ``_copy`` copies only a collection's schema, so the CLI copies the rows and checks the
  counts match.
- Not available on v2, and refused with a message rather than approximated: ``rename-table``
  (use ``copy-table`` then ``delete-table``), ``similarity``, and ``--use-job``.
- A schema inferred by ``quick-add-table`` writes its text analyzers as v2 aliases
  (``english``) on v2; a language analyzer with custom stop or key words has no v2 form and is
  refused.

Deprecation
^^^^^^^^^^^

Running a database command without ``--api-version`` or ``AITO_API_VERSION`` still uses v1,
but now emits a ``FutureWarning``: **the CLI's default becomes v2 in aitoai 2.0**. Changing a
command-line tool's default is a breaking change, so it waits for the next major (the rule
since 1.0: the major says which API is the default). To keep v1 after 2.0, set
``AITO_API_VERSION=v1`` now, or pin ``aitoai<2``.

Local server and profiles
^^^^^^^^^^^^^^^^^^^^^^^^^

- ``aito start | stop | status | logs | keys | upgrade | profile``: run a local Aito in Docker (pinned image, ports on
  127.0.0.1, volume ``aito-state``) and store its keys in a profile. They work on a bare ``pip install aitoai``, without the
  ``[cli]`` extra. ``aito serve``, ``run`` and ``up`` print a hint: they are reserved for a possible foreground mode.
  Design: ``docs/adr/0001-local-server-cli.md``.
- ``aito.Client()`` with no arguments resolves the instance: ``AITO_URL`` (or ``AITO_INSTANCE_URL``) and ``AITO_API_KEY``,
  then the active profile (``AITO_PROFILE``). A key stored in a profile is only sent to that profile's URL.
- The CLI's ``--profile`` defaults to the active profile (``default`` unless ``aito start`` or ``aito profile use`` set
  another), and ``AITO_URL`` is accepted, winning over ``AITO_INSTANCE_URL`` as in the SDK. A URL given by flag or
  environment is no longer sent the key of a local server's profile (``aito start``) stored for another URL; profiles from
  ``aito configure`` resolve as before.
- ``~/.config/aito/credentials`` is written owner-only (0600) by ``aito configure`` too, and follows ``XDG_CONFIG_HOME``.

SDK
^^^

- ``jsonschema`` is accepted from 3 up to (not including) 5. The ``~=3.0`` pin from 2019 conflicted
  with most current environments, which use 4.x. Tested on 3.2.0 and 4.26.0.
- A client given an instance URL without a scheme or host (``localhost:9005``) now says so and names
  the fix, ``http://127.0.0.1:9005``. It used to fail inside ``requests`` with "No connection adapters
  were found", or, on v1, with the catch-all "please check your credentials". v2 raises
  ``ValueError`` and v1 raises its ``Error``, both before any request is made.
- PyPI's Documentation link points at the v2 SDK page, https://aito.ai/docs/api/v2/python-sdk/.


1.0.0
-----

**Breaking.** ``aito.Client`` is now the **v2** client, and the paths deprecated in 0.7 are
removed. This is the major release that 0.7 announced; there is no other breaking change.

Migrating
^^^^^^^^^

- To stay on v1, change one line: ``from aito.v1 import Client`` (or pin ``aitoai<1``).
- Code that already imports ``aito.v1`` or ``aito.v2`` explicitly is unaffected.

=================================================  ================================================
Removed                                            Use instead
=================================================  ================================================
``from aito.client import AitoClient``             ``from aito.v1 import Client``
``import aito.api as aito_api``                    ``import aito.v1.api as aito_api``
``from aito.client.requests import ...``           ``from aito.v1.requests import ...``
``from aito.client.responses import ...``          ``from aito.v1.responses import ...``
``from aito.client.v2 import AitoClientV2``        ``from aito.v2 import Client``
=================================================  ================================================

Importing a removed path raises an ``ImportError`` that names its replacement.

SDK
^^^

- ``aito.Client`` resolves to ``aito.v2.Client`` (``DEFAULT_API_VERSION = 'v2'``).
- ``aito.client``, ``aito.client.v2`` and ``aito.api`` removed.
- The ``aito`` command-line tool still talks to the v1 API, and keeps doing so throughout 1.x:
  v2 support will arrive as an opt-in, and the CLI's default moves to v2 only in 2.0.

0.7.0
-----

Each Aito API version now has its own package, and ``aito.Client`` names the default.
**Nothing changes meaning in this release**: every import that worked in 0.6 still works and
resolves to the same object. The breaking change is to *installation* — see below.

Migrating
^^^^^^^^^

=================================================  ================================================
Before 0.7 (deprecated, removed in 1.0)            From 0.7
=================================================  ================================================
``from aito.client import AitoClient``             ``from aito.v1 import Client``
``import aito.api as aito_api``                    ``import aito.v1.api as aito_api``
``from aito.client.requests import ...``           ``from aito.v1.requests import ...``
``from aito.client.v2 import AitoClientV2``        ``from aito.v2 import Client``
``from aito.client.v2 import AitoV2Error``         ``from aito.v2 import Error``
=================================================  ================================================

The old paths emit a ``DeprecationWarning`` naming the replacement.

**Installing the CLI now needs the extra.** ``pip install aitoai`` installs the API clients
(requests, jsonschema, aiohttp, ndjson). The command-line tool, schema inference and file
conversion need the dataframe toolchain — pandas, fastparquet, openpyxl, xlrd, langdetect,
argcomplete — which moved to ``pip install 'aitoai[cli]'``. Without it, ``aito`` prints the
install command instead of a traceback, and the affected functions raise an ``ImportError``
that names it.

SDK
^^^

- ``aito.v1`` and ``aito.v2`` packages. Their meaning never changes. ``aito.v2`` no longer
  lives under ``aito.client``, so importing it loads no part of the v1 stack at all.
- ``aito.Client``, the current default — **v1 throughout 0.x**. It moves only on a major
  release: 1.0 makes it v2. Production code should import the explicit version.
- Version-neutral names: ``aito.v1.Client``, ``aito.v2.Client``, ``aito.v2.Error``,
  ``aito.v2.ResponseError``. The prefixed names remain as aliases.
- ``aito.client``, ``aito.client.v2`` and ``aito.api`` are deprecated shims. ``aito.client``
  stays **v1** — it does not follow the default, because code that says ``aito.client``
  means v1.
- Fixed the ``SyntaxWarning: invalid escape sequence`` that every import printed on
  Python 3.12+.

Docs
^^^^

- The v2 quickstart in the README and the SDK guide now runs verbatim against the public
  read-only sandbox. It used to predict ``gl_code`` from a ``vendor`` column that the
  sandbox's ``invoices`` table does not have, so a copy-paste failed with
  ``Field not found: gl_code``.
- Documented ``having``: it keeps only the predicted values seen with the evidence, and
  accepts nothing but the per-candidate frequency ``$f``.

0.6.3
-----

The ``aito`` CLI no longer imports pandas before it can print its own version.

SDK
^^^

Fixed
"""""

- ``aito -V``, ``aito list`` and every command that touches no data no longer load
  **pandas** and **numpy**. Building the CLI parser imports every subcommand module, and
  one of those reached :py:mod:`aito.utils.data_frame_handler`, which imported pandas at
  module scope. 0.6.2 made the *library* light to import but left the CLI paying the same
  cost — and failing outright wherever numpy's compiled extensions could not load
- pandas is now imported inside the two methods of
  :py:class:`~aito.utils.data_frame_handler.DataFrameHandler` that call it. ``convert``
  and the file-reading commands pull it when they run, which is when it is needed.
  :py:mod:`aito.cli.parser` already deferred ``sql_connection`` the same way

0.6.2
-----

Importing the v2 client no longer drags in the v1 stack's heavy dependencies.

SDK
^^^

Fixed
"""""

- ``from aito.client.v2 import AitoClientV2`` no longer imports **pandas**, **numpy**,
  **aiohttp** or **langdetect**. The v2 client is a plain HTTP client whose only
  third-party dependency is ``requests``, but importing a submodule runs the parent
  package's ``__init__``, and that chain reached :py:mod:`aito.schema`, which imported
  pandas at module scope. Beyond the weight, it meant a service that had never touched a
  dataframe **failed to start** wherever numpy's compiled extensions could not load.
  Found by the first application to adopt the v2 client
- ``pandas`` and ``langdetect`` are now imported inside the functions in
  :py:mod:`aito.schema` that use them, and ``aiohttp`` inside the asynchronous paths of
  :py:class:`~aito.client.AitoClient`. Every feature behaves as before; only the moment
  of import changed. The v1 client and the CLI import faster as a side effect
- Import cost of ``import aito.client.v2``: 933 modules before, 409 after

.. note::

  ``pip install aitoai`` still installs pandas and the other file-format and CLI
  dependencies -- they remain in ``install_requires``. Moving them behind extras
  (``aitoai[cli]``) is a breaking packaging change and is tracked separately.

0.6.1
-----

Follow-ups from the first real consumer of the v2 client, and from Aito engine v2.7.0.

SDK
^^^

Added
"""""

- :py:func:`~aito.client.v2.client.AitoClientV2.match` — rank the candidate values of a
  link field against some evidence, the operator behind record matching (a bank payment
  against the invoice it settles). Deliberately absent in 0.6.0 because ``_match`` could
  not rank on v2; engine v2.7.0 fixed that, so the reason is gone. Hits carry v1's
  ``feature`` and ``field`` keys alongside ``$p`` and ``$value`` — v2 keeps a v1 key and
  adds the v2 one rather than replacing it
- ``on_response`` — an optional callback invoked with the raw ``requests.Response`` after
  every call, successful or not. The only way to reach what the parsed body does not
  carry: notably ``x-aitoai-response-time``, Aito's own server-side processing time, which
  is what an application should show rather than the round trip. v2 did not send that
  header at all before engine v2.7.0

Engine v2.7.0 behaviour
"""""""""""""""""""""""

- ``_estimate`` / ``_aggregate`` / ``_evaluate`` now return the same envelope whichever
  storage engine answers. The client's tolerance for the older bare shape is kept, so one
  client works against both an older engine and a current one
- ``_estimate`` on a legacy table carries both ``data.value`` and ``data.estimate``.
  :py:attr:`~aito.client.v2.responses.V2EstimateResponse.value` prefers ``value``
- ``_batch`` now returns the documented ``{kind, data}`` envelope instead of a bare array,
  with each element tagged ``kind: "rows"``. Both forms are still accepted
- Errors from the schema and data endpoints are now the structured ``error`` kind, so
  :py:attr:`~aito.client.v2.errors.AitoV2Error.code` is populated on them. The
  status-code fallback in :py:attr:`~aito.client.v2.errors.AitoV2Error.is_not_found`
  is kept for older engines

0.6.0
-----

This version adds a client for the Aito **v2** API.

SDK
^^^

Aito v2 client
""""""""""""""

- Added :py:class:`~aito.client.v2.client.AitoClientV2`, a client for the v2 API, in the new
  :py:mod:`aito.client.v2` package. The v1 :py:class:`~aito.client.AitoClient` is unchanged;
  v2 is a separate class rather than a flag, because the response shapes genuinely differ.
  The reasoning is written up in ``docs/v2-client-design.md``
- Query methods address the **enforced named endpoints** (``_predict``, ``_search``,
  ``_recommend``, ``_relate``), so posting a body whose mode does not match the operation is a
  ``400`` naming the right endpoint rather than a silently different query.
  :py:func:`~aito.client.v2.client.AitoClientV2.query` posts to the universal ``_query``
- Added typed responses: :py:class:`~aito.client.v2.responses.V2RowsResponse`,
  :py:class:`~aito.client.v2.responses.V2EstimateResponse`,
  :py:class:`~aito.client.v2.responses.V2AggregateResponse`,
  :py:class:`~aito.client.v2.responses.V2EvaluationResponse` and
  :py:class:`~aito.client.v2.responses.V2BatchResponse`
- Predicted values are read as ``$value``, v2's own name for them. They are deliberately not
  aliased back to v1's ``feature``
- Schema, data and environment operations: create and delete collections, batch upload,
  ``optimize``, ``_modify``, ``_delete``, and branching or deleting an environment

Errors and warnings
"""""""""""""""""""

- :py:class:`~aito.client.v2.errors.AitoV2Error` exposes v2's machine-readable error
  ``code`` (``not_found``, ``request.invalid``, ``query.invalid``, ...) alongside the HTTP
  status, so a caller branches on the code instead of matching text in the message.
  :py:attr:`~aito.client.v2.errors.AitoV2Error.is_not_found` covers the drop-if-exists idiom
- The v2 ``warnings`` channel is surfaced on every response as
  :py:attr:`~aito.client.v2.responses.V2Response.warnings`. The client's ``on_warning``
  argument (``'ignore'``, ``'log'``, ``'raise'``) decides what happens to them — ``'raise'``
  turns a query the server had to broaden into a hard failure
- Environment names that the engine reserves (``_``, ``env.``, ``release.`` prefixes) are
  rejected locally with a message naming the fix

Known API behaviour handled by the client
"""""""""""""""""""""""""""""""""""""""""

- ``_estimate``, ``_aggregate`` and ``_evaluate`` return the ``{kind, data}`` envelope for a
  v2 collection but the flat v1 shape for a legacy table served by the compatibility shim.
  The response classes read both, so ``.value`` and ``.accuracy`` work either way
- ``relate`` takes a list of field names on v2 where v1 took a bare string. A single name
  given as a string is wrapped for you

Examples
""""""""

- Added ``examples/v2_quickstart.py``, a runnable end-to-end script that creates a
  collection, loads it, predicts, explains, evaluates and drops it again

0.5.4
-----

This version adds support for new Aito schema types and improves schema inference accuracy.

SDK
^^^

Schema Type Support
"""""""""""""""""""

- Added support for **Json** type (:py:class:`~aito.schema.AitoJsonType`) for columns containing dictionaries or complex nested structures
- Added support for **Array types** (``Boolean[]``, ``Int[]``, ``Decimal[]``, ``String[]``) with automatic element type inference
- Array columns are automatically detected when all non-null values are lists

Improved Schema Inference
"""""""""""""""""""""""""

- **Natural language detection**: Text fields containing natural language (sentences with punctuation, common words) now correctly use language analyzers instead of delimiter analyzers, even when delimiters like commas are present
- **Integer preference**: Floating-point values that are whole numbers (e.g., ``1.0``, ``2.0``) are now inferred as ``Int`` instead of ``Decimal``
- **Date pattern detection**: Date strings in common formats (ISO, US, EU) are now inferred as ``String`` type without analyzer, enabling exact matching

0.5.3
-----

This version updates Python version support and modernizes the project infrastructure.

General
^^^^^^^

- Dropped support for Python 3.6, 3.7, and 3.8 (all end-of-life). Minimum supported version is now Python 3.9.
- Updated CI/CD to test only on Python 3.11.
- Migrated documentation hosting from ReadTheDocs to GitHub Pages.
- Added ``./do deploy-docs`` command for manual documentation deployment.

0.5.2
-----

This version adds support for additional Aito API endpoints and helper classes for data modifications.

SDK
^^^

- Added :py:func:`~aito.api.estimate` function for the `Estimate API <https://aito.ai/docs/api/#post-api-v1-estimate>`__
- Added :py:func:`~aito.api.aggregate` function for the `Aggregate API <https://aito.ai/docs/api/#post-api-v1-aggregate>`__
- Added :py:func:`~aito.api.modify` function for the `Modify API <https://aito.ai/docs/api/#post-api-v1-data-modify>`__
- Added :py:func:`~aito.api.batch` function for the `Batch API <https://aito.ai/docs/api/#post-api-v1-batch>`__
- Added helper classes for modify operations: :py:class:`~aito.client.requests.Insert`, :py:class:`~aito.client.requests.Update`, :py:class:`~aito.client.requests.Delete`
- Added corresponding request and response classes: ``EstimateRequest``, ``EstimateResponse``, ``AggregateRequest``, ``AggregateResponse``, ``ModifyRequest``, ``ModifyResponse``, ``BatchRequest``, ``BatchResponse``

0.5.1
-----

This version adds support for multitenant Aito instances and array datatypes.

SDK
^^^

- Added support for multitenant instance URLs (e.g., ``https://shared.aito.ai/db/my-database``)
- Added ``is_multitenant`` property to :py:class:`~aito.client.AitoClient` to detect multitenant instances
- File upload operations now automatically use streaming batch uploads for multitenant instances,
  as S3 file upload is not available in multitenant environments
- Added support for array datatypes: ``Boolean[]``, ``Int[]``, ``Decimal[]``, ``String[]``, ``Text[]``

0.5.0
-----

Parquet file format support added.

Library dependencies updated to more modern versions. E.g. Pandas 2 is now supported.

0.4.3
-----
 This version adds better support for performing jobs on Aito.

 - There's a new command `optimize-table` (`<https://aito.ai/docs/api/#post-api-v1-data-table-optimize>`), which can
    be used to improve query times at the expense of slower writes.
 - Optimize, described above, now runs as a job by default (`<https://aito.ai/docs/api/#post-api-v1-jobs-query>`_). This is
   to avoid timeouts during the operation on non-trivial tables.

0.4.2
-----
 This version fixes a validation discrepancy between Aito Core and the SDK. Previously the
 SDK has allowed creating tables with names containing whitespaces. This is a validation bug,
 since the validation was performed in a slightly different way, depending on the context.

 Now the SDK does no longer allow whitespaces in the names and gives a validation error if
 the user tries to create a table with an disallowed name.

0.4.1
-----

In this version the data conversions and especially CSV reading have been made more robust
and lenient.

Errors regarding large integers have been managed by converting integer fields
with out-of-bounds values into string fields. Issues caused by extra commas in CSV are now
treated by ignoring the additional commas and issuing a warning in the log.

Schema inference has been improved by inferring String type for the empty columns instead of
Decimal type. Schema inference no more fails in situations, where the column contains only
whitespaces.

SDK
^^^

aito.schema package now contains DataSeriesProperties, which is used to infer a column's
Aito datatype. DataSeriesProperties now keeps track of the smallest and the largest
value in the series in order to infer a type according to the number bounds:

  - :py:class:`~aito.schema.DataSeriesProperties`

0.4.0
-----

This version contains changes on how you make requests with the :py:class:`~aito.client.AitoClient`.
In addition to specifying the request method and endpoint as before, you can now use different
:py:mod:`Request objects <aito.client.requests>` or use the endpoint methods in the API,
i.e: :py:func:`aito.api.predict`.
The client now returns enriched :py:mod:`Response objects <aito.client.responses>` instead of JSON as before.

Helper methods of the AitoClient, e.g: create_table, are moved to the :py:mod:`aito.api` module.

You can now execute requests from the CLI.


SDK
^^^

- Schema objects validation in the :py:mod:`aito.schema` module is improved.
- Refactored the client into the **aito.client** subpacakge:
  - Added the :py:mod:`aito.client.requests` subpackage which contains Request Classes for the **AitoClient**.
  - Added the :py:mod:`aito.client.responses` subpackage which contains Response Classes returned by the **AitoClient**.
  - You can import the **AitoClient** the same way as before:

    .. code-block:: python

      from aito.client import AitoClient

    You can import the request and response classes directly from the subpackage:

    .. code-block:: python

      from aito.client import PredictRequest, PredictResponse

AitoClient
""""""""""

  - The **AitoClient.request** method no longer takes positional arguments. You now have to specify either `request_obj` or `method` and `endpoint`.
  - Both **AitoClient** and **AitoClient.request** now have a `raise_for_status` argument which controls whether the client should raise or return an **aito_client.RequestError** object when an error occurs during sending a request.
  - Added the **aito.AitoClient.async_request** method to execute a request asynchronously using `aiohttp ClientSession`_
  - The **async_requests** method is deprecated, use **AitoClient.batch_requests** instead.


API functions
"""""""""""""
- Helper methods of the AitoClient are moved to the :py:mod:`aito.api` module. The functions in the api module takes an **AitoClient** object as the first argument

  .. code-block:: python

    from aito.client import AitoClient
    from aito.api import get_database_schema

    client = AitoClient(your_instance_url, your_instance_api_key)
    get_database_schema(client)

- Added the endpoint methods to send a query to Aito API Endpoint: **search**, **predict**, **recommend**, **evaluate**, **similarity**, **match**, **relate**, **generic_query**
- Added the following new api functions: **create_column**, **get_column_schema**, **delete_column**,  **delete_entries**, **quick_add_table**,  **quick_predict (BETA)** and **quick_predict_and_evaluate (BETA)**

CLI
^^^
- Added the following commands to send a query to Aito API Endpoint: **search**, **predict**, **recommend**, **evaluate**, **similarity**, **match**, **relate**, **generic-query**
- Added the **create-database** command to create database using the Database Schema
- Removed the **--encoding** flag in the **convert** and the **infer-table-schema** command
- **Beta**: Added the **quick-predict** command to generate an example predict query and evaluate its performance

0.3.1
-----

- Improved and fixed error codes in documentation
- Added the :py:func:`aito.schema.AitoColumnTypeSchema.infer_from_samples` function that infers the Column Type from samples.

0.3.0
-----

SDK
^^^

Refactoring
"""""""""""
- | The :py:mod:`aito.client` module is moved from the **sdk** subpackage to the main **aito** package.
  | You can now import the :py:class:`~aito.client.AitoClient` by:

  .. code-block:: python

    from aito.client import AitoClient
    # previously: from aito.sdk.aito_client import AitoClient

- | The :py:mod:`~aito.utils.data_frame_handler` and :py:mod:`~aito.utils.sql_connection` module is moved from the **sdk** subpackage to the **utils** subpackage.
  | You can now import the :py:class:`~aito.utils.data_frame_handler.DataFrameHandler` and :py:class:`~aito.utils.sql_connection.SQLConnection` by:

  .. code-block:: python

    from aito.utils.data_frame_handler import DataFrameHandler
    # previously: from aito.sdk.data_frame_handler import DataFrameHandler
    from aito.utils.sql_connection import SQLConnection
    # previously: from aito.sdk.sql_connection import SQLConnection

New features
""""""""""""

- Added the :py:mod:`aito.schema` module which contains the component object of the Aito Schema including:

  - :py:class:`~aito.schema.AitoAnalyzerSchema`
  - :py:class:`~aito.schema.AitoDataTypeSchema`
  - :py:class:`~aito.schema.AitoColumnTypeSchema`
  - :py:class:`~aito.schema.AitoTableSchema`
  - :py:class:`~aito.schema.AitoDatabaseSchema`

  Please go to the :py:mod:`module page <aito.schema>` for a full list of the supported components

- Minor changes:

  - Improved `Analyzer`_ inference that can now detect `Delimiter Analyzer`_ and is exposed at :py:func:`aito.schema.AitoAnalyzerSchema.infer_from_samples`
  - :py:func:`aito.client.AitoClient.get_table_schema` and :py:func:`aito.client.AitoClient.get_database_schema` now return the schema object instead of the JSON response
  - :py:func:`aito.client.AitoClient.create_table`, :py:func:`aito.utils.data_frame_handler.DataFrameHandler.convert_df_using_aito_table_schema` and :py:func:`aito.utils.data_frame_handler.DataFrameHandler.convert_file` now also support input of AitoTableSchema object
  - :py:func:`aito.client.AitoClient.query_entries` now returns a list of table entries instead of the JSON response
  - :py:func:`aito.client.AitoClient.query_entries` and :py:func:`aito.client.AitoClient.query_all_entries` now supports the ``select`` keyword to select the fields of an entry

Deprecation
"""""""""""

- The **SchemaHandler** is deprecated and will be removed in an upcoming release. To migrate:

  - **SchemaHandler.infer_aito_types_from_pandas_series** -> :py:func:`aito.schema.AitoDataTypeSchema.infer_from_samples`
  - **SchemaHandler.infer_table_schema_from_pandas_data_frame** -> :py:func:`aito.schema.AitoTableSchema.infer_from_pandas_dataframe`
  - **SchemaHandler.validate_table_schema** -> :py:func:`aito.schema.AitoTableSchema.from_deserialized_object`


CLI
^^^
- Removed the ``database`` command. All the database operations are now exposed as follows:

  - **aito database quick-add-table** -> **aito quick-add-table**
  - **aito database create-table** -> **aito create-table**
  - **aito database delete-table** -> **aito delete-table**
  - **aito database delete-database** -> **aito delete-database**
  - **aito database upload-entries** -> **aito upload-entries**
  - **aito database upload-file** -> **aito upload-file**
  - **aito database upload-data-from-sql** -> **aito upload-data-from-sql**
  - **aito database quick-add-table-from-sql** -> **aito quick-add-table-from-sql**

- Added the following commands:

  - ``configure``: configure your Aito instance
  - ``get-table``: return the schema of the specified table
  - ``show-tables``: show the existing tables in the Aito instance
  - ``copy-table``: copy a table
  - ``rename-table``: rename a table
  - ``get-database``: return the schema of the database

- Removed dotenv file support (**-e** flag).

0.2.2
-----

- Added missing import warnings to Aito client.
- Updated AitoClient API documentation.

0.2.1
-----

- :py:class:`~aito.client.AitoClient` :py:func:`~aito.client.AitoClient.upload_entries` now accepts `generators`_ as well as lists.

- :py:class:`~aito.client.AitoClient` **upload_entries_by_batches** is deprecated and will be removed in an upcoming release, use :py:func:`~aito.client.AitoClient.upload_entries` instead.


0.2.0
-----

CLI
^^^

- Added a version flag (``--version``) and verbosity level flags (``--verbose`` and ``--quiet``) to the CLI.
- The CLI now returns more concise error messages. Use ``--verbose`` mode if you want to see the comprehensive error message with stack info.
- The ODBC driver name for SQL functions is now specified by an environment variable (``SQL_DRIVER``) or a flag (``--driver``) instead of a required argument as before. For example::

    $ aito infer-table-schema from-sql --driver "PostgreSQL Unicode" "SELECT * FROM tableName"....

  instead of::

    $ aito infer-table-schema from-sql PostgreSQL Unicode" "SELECT * FROM tableName"....


SDK
^^^

- Renamed the ``utils`` package to ``sdk``. Please change the import statement accordingly. For example::

    from aito.sdk.aito_client import AitoClient

- Changes in AitoClient:

  - The class now requires the instance URL (the ``instance_url`` argument) instead of  the instance name (the ```instance_name``` argument).
  - Improve error handling to use Aito response error message.
  - Remove the ``async_same_requests`` function.
  - Rename the arguments of the ``async_request`` function:

    - request_methods -> methods
    - request_paths -> endpoints
    - request_data -> queries

  - ``async_request`` now returns errors if some requests failed.
  - Rename the arguments of the ``request`` function:

    - req_method -> method
    - path -> endpoint
    - data -> query

  - Rename the following functions:

    - put_table schema -> create_table
    - put_database_schema -> create_database
    - check_table_existed -> check_table_exists
    - populate_table_entries -> upload_entries
    - populate_table_entries_by_batches -> upload_entries_by_batches
    - populate_table_by_file_upload -> upload_binary_file
    - query_table_entries -> query_entries

  - Add ``upload_file`` function to upload a file using the its path instead of its file object
  - Add ``optimize_table`` function and add optimize option after data upload
  - Add `Job <https://aito.ai/docs/api/#post-api-v1-jobs-query>`_ related functions: ``create_job``, ``get_job_status``, ``get_job_result``, and ``job_request``
  - Add `Query <https://aito.ai/docs/api/#post-api-v1-query>`_ related functions: ``get_table_size``, ``query_entries``, ``query_all_entries``, and ``download_table``

0.1.2
-----

- Fix a bug when converting or uploading a file in Windows due to tempfile permission
- Fix a bug that requires conversion between String and Text column
- Add compatibility with Python 3.7 and 3.8

0.1.1
-----

- Fix a bug that requires database name for sql\_function
- No longer requires both read-only and read-write key for setting up the credentials.
   (Use ``AITO_API_KEY`` instead of ``AITO_RW_KEY`` and ``AITO_RO_KEY``)

0.1.0
-----

- Integration with SQL. You can now infer table schema, upload data,
   quick add table from the result of a SQL query.

Supported database:

- Postgres
- MySQL

0.0.4
-----

- Change ``client`` task to ``database`` task
- Requires Aito instance name instead of full URL (use ``-i`` flag instead of ``-u`` flag)
- Support tab completion with arg complete

0.0.3
-----

- Add ``quick-add-table, create-table, delete-table, delete-databse, list`` database operation
- Remove the option to create and use table schema from file-upload
- Convert always use standard out
- Improved documentation

.. _aiohttp ClientSession: https://docs.aiohttp.org/en/stable/client_reference.html#client-session
.. _generators: https://aito-python-sdk.readthedocs.io/en/latest/sdk.html#sdkuploaddata
.. _Column Type: https://aito.ai/docs/api/#schema-column-type
.. _Analyzer: https://aito.ai/docs/api/#schema-analyzer
.. _Delimiter Analyzer: https://aito.ai/docs/api/#schema-delimiter-analyzer
