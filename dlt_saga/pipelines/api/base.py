"""Base pipeline for REST API sources."""

import json
import logging
import threading
import time
from base64 import b64encode
from dataclasses import asdict
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Dict,
    Iterable,
    Iterator,
    Optional,
    Tuple,
    Type,
    Union,
)
from urllib.parse import parse_qs, quote_plus, urljoin, urlsplit

if TYPE_CHECKING:
    from dlt_saga.utility.secrets.secret_str import SecretStr

import dlt
import requests
from dlt.sources.helpers.requests import Client
from requests.exceptions import ChunkedEncodingError

from dlt_saga.pipelines.api.config import ApiConfig, TokenRequest
from dlt_saga.pipelines.api.rate_limit import RateLimitedHTTPAdapter, RequestRateLimiter
from dlt_saga.pipelines.base_pipeline import BasePipeline
from dlt_saga.pipelines.watermark import read_destination_watermark
from dlt_saga.utility.http_errors import response_body_snippet

logger = logging.getLogger(__name__)

# Rate limiting and server-side errors.
_RETRY_STATUSES = frozenset({429, *range(500, 600)})
# Timeout covers connect and read timeouts; ConnectionError covers DNS failures
# and reset/refused connections; ChunkedEncodingError a body cut off mid-transfer.
_RETRY_EXCEPTIONS = (requests.Timeout, requests.ConnectionError, ChunkedEncodingError)
# Upper bound on one wait, including one the server asks for.
_MAX_RETRY_DELAY_SECONDS = 300
# Connection pool size of the rate-limited adapter, matching dlt's Client default.
_MAX_CONNECTIONS = 50
_paced_adapter_guard = threading.Lock()

# Tokens fetched for ``auth_type: token_request``, keyed by the configured token
# request (secret references, not resolved values).
_tokens: Dict[str, str] = {}
_token_locks: Dict[str, threading.Lock] = {}
_token_locks_guard = threading.Lock()


def _token_lock(key: str) -> threading.Lock:
    """Return the lock serialising token requests for one configured request."""
    with _token_locks_guard:
        return _token_locks.setdefault(key, threading.Lock())


class ApiRequestError(ValueError):
    """Raised when an API request fails in :meth:`BaseApiPipeline._send_request`.

    Subclasses ``ValueError`` so existing ``except ValueError`` handling still
    catches it, while carrying the HTTP ``status_code`` (and request ``url``) so a
    caller can branch on the failure kind instead of parsing the message string.
    The motivating case is an adapter walking a parent list and fetching a
    per-parent sub-resource, where a ``404`` means "this parent has none" and is
    expected, while a ``401``/``429``/``5xx``/timeout must abort::

        try:
            return list(self._paginate(child_endpoint, ...))
        except ApiRequestError as e:
            if e.status_code == 404:
                return []   # sub-resource genuinely absent for this parent
            raise           # auth, rate limit, server error, timeout -> abort

    ``status_code`` is ``None`` for the non-HTTP paths (timeout, connection
    error, other transport failures), which is itself the signal that the failure
    carried no HTTP status.

    The message carries only a short summary of the response body;
    ``response_text`` holds the full, unredacted body for an adapter that parses
    a structured error payload (``None`` on the non-HTTP paths).
    """

    def __init__(
        self,
        message: str,
        *,
        status_code: Optional[int] = None,
        url: Optional[str] = None,
        response_text: Optional[str] = None,
    ):
        super().__init__(message)
        self.status_code = status_code
        self.url = url
        self.response_text = response_text


class BaseApiPipeline(BasePipeline):
    """Base pipeline for ingesting data from REST APIs.

    This pipeline provides generic functionality for calling REST APIs,
    handling authentication, and extracting data from JSON responses.

    Specific APIs can inherit from this class and override methods as needed.
    A subclass with its own config dataclass sets ``config_class`` to it.
    """

    config_class: ClassVar[Type[ApiConfig]] = ApiConfig

    def __init__(self, config: Dict[str, Any], log_prefix: str = None):
        """Initialize API pipeline.

        Args:
            config: Configuration dictionary
            log_prefix: Optional prefix for log messages
        """
        super().__init__(config, log_prefix)

        self.api_config = self._create_api_config(config)

    def _create_api_config(self, config_dict: Dict[str, Any]) -> ApiConfig:
        """Build the pipeline's config object from ``config_class``.

        Args:
            config_dict: Configuration dictionary

        Returns:
            ApiConfig (or subclass) object
        """
        return self.config_class.from_dict(config_dict)

    def _get_auth_headers(self) -> Dict[str, str]:
        """Get authentication headers based on auth config.

        Returns:
            Dictionary of headers to add to request
        """
        if not self.api_config.auth_type or self.api_config.auth_type == "none":
            return {}

        headers = {}

        if self.api_config.auth_type == "api_key":
            if self.api_config.auth_location == "query":
                return {}  # sent as a query parameter by _get_auth_params
            # API key in custom header
            header_name = self.api_config.auth_header_name or "X-API-Key"
            token = self._resolve_token(self.api_config.auth_token)
            headers[header_name] = token

        elif self.api_config.auth_type == "bearer":
            # Bearer token in Authorization header
            token = self._resolve_token(self.api_config.auth_token)
            headers["Authorization"] = f"Bearer {token}"

        elif self.api_config.auth_type == "basic":
            # HTTP Basic auth: base64("username:password") in the Authorization
            # header (RFC 7617). Both halves are resolved through the secret layer.
            username = self._resolve_token(self.api_config.auth_username)
            password = self._resolve_token(self.api_config.auth_password)
            credentials = b64encode(f"{username}:{password}".encode()).decode("ascii")
            headers["Authorization"] = f"Basic {credentials}"

        elif self.api_config.auth_type == "token_request":
            token = self._access_token()
            if self.api_config.auth_header_name:
                headers[self.api_config.auth_header_name] = token
            else:
                headers["Authorization"] = f"Bearer {token}"

        return headers

    def _access_token(self) -> str:
        """Return the token for ``auth_type: token_request``, requested on first use.

        The token is shared by every pipeline in the process configured with the
        same token request, so pipelines running in parallel authenticate once.
        After a 401 a new one is requested only while the shared token is still
        the rejected one; otherwise another pipeline has already renewed it.
        """
        request = self.api_config.auth_token_request
        if request is None:
            raise ValueError("auth_type 'token_request' requires auth_token_request")

        key = json.dumps(asdict(request), sort_keys=True, default=str)
        rejected = getattr(self, "_rejected_token", None)
        # Held through the request, so concurrent pipelines wait for one answer.
        with _token_lock(key):
            token = _tokens.get(key)
            if token is None or token == rejected:
                token = self._request_token(request)
                _tokens[key] = token
        # Consumed: an API that hands the same token out again must not be asked
        # for a new one on every request.
        self._rejected_token = None
        self._sent_token = token
        return token

    def _request_token(self, request: TokenRequest) -> str:
        """Send the token request and return the token from its response.

        Raises:
            ApiRequestError: If the request fails or the response carries no
                token. The message names the keys that were sent and received,
                never their values.
        """
        from dlt_saga.utility.secrets import register_secret
        from dlt_saga.utility.secrets.resolver import SecretResolver

        kwargs: Dict[str, Any] = {}
        if request.headers:
            kwargs["headers"] = SecretResolver.resolve_dict(request.headers)
        if request.body is not None:
            encoding = "json" if request.body_format == "json" else "data"
            kwargs[encoding] = SecretResolver.resolve_dict(request.body)

        self.logger.debug(f"Requesting access token: POST {request.url}")
        try:
            response = self._send_request("POST", request.url, **kwargs)
        except ApiRequestError as error:
            raise ApiRequestError(
                f"Token request to {request.url} failed (body keys: "
                f"{sorted(request.body or {})}, header keys: "
                f"{sorted(request.headers or {})}): {error}",
                status_code=error.status_code,
                url=error.url,
                response_text=error.response_text,
            ) from error

        try:
            payload = response.json()
        except ValueError as error:
            raise ApiRequestError(
                f"Token request to {request.url} did not return JSON",
                url=request.url,
            ) from error

        # A response that is a bare string is the token; there is no path to follow.
        if isinstance(payload, str):
            token = payload
        else:
            token = self._resolve_json_path(payload, request.token_path)
        if not isinstance(token, (str, int)) or isinstance(token, bool) or not token:
            received = sorted(payload) if isinstance(payload, dict) else []
            raise ApiRequestError(
                f"Token response from {request.url} has no token at "
                f"'{request.token_path}' (response keys: {received})",
                url=request.url,
            )

        token = str(token)
        register_secret(token)
        return token

    def _refresh_auth(self) -> bool:
        """Give up the credentials the API just answered 401 to.

        Under ``auth_type: token_request`` the token last sent is marked as
        rejected, so the next :meth:`_get_auth_headers` call replaces it.
        Override in an adapter that manages its own token to discard that one.

        Returns:
            True when there are credentials to renew; :meth:`_make_request` then
            repeats the request once.
        """
        if self.api_config.auth_type != "token_request":
            return False
        self._rejected_token = getattr(self, "_sent_token", None)
        return True

    def _get_auth_params(self) -> Dict[str, str]:
        """Get authentication query parameters based on auth config.

        Non-empty only for ``auth_type: api_key`` with ``auth_location: query``.
        A query-string credential ends up in the request URL, which ``requests``
        embeds (URL-encoded) in its exception messages, so the key is registered
        for log redaction in both raw and encoded form. Request headers are
        never logged, so the header path needs no equivalent.

        Returns:
            Dictionary of query parameters to add to request
        """
        cfg = self.api_config
        if cfg.auth_type != "api_key" or cfg.auth_location != "query":
            return {}
        if not cfg.auth_param_name:
            raise ValueError("auth_location: query requires auth_param_name")

        from dlt_saga.utility.secrets import register_secret

        token = self._resolve_token(cfg.auth_token)
        register_secret(token)
        register_secret(quote_plus(token))
        return {cfg.auth_param_name: token}

    def _resolve_token(self, token: Union[str, "SecretStr", None]) -> str:
        """Resolve a token value.

        Args:
            token: A secret URI (e.g. ``googlesecretmanager::project::secret``,
                ``env_secret::VAR``), a plain value, or a ``SecretStr``.

        Returns:
            Resolved token value.
        """
        from dlt_saga.utility.secrets import resolve_secret

        if not token:
            raise ValueError("Token value is required")

        # resolve_secret handles secret URIs, SecretStr, and plain values.
        return resolve_secret(token)

    def _extract_data_from_response(self, response_data: Any) -> list:
        """Extract data array from response using response_path.

        Args:
            response_data: Parsed JSON response

        Returns:
            List of records to load
        """
        if not self.api_config.response_path:
            # No path specified - response should already be a list
            if isinstance(response_data, list):
                return response_data
            else:
                raise ValueError(
                    f"Response is not a list and no response_path specified. "
                    f"Got: {type(response_data)}"
                )

        # Navigate to data using dot notation (e.g., "data.users" or "sites")
        current = response_data
        for key in self.api_config.response_path.split("."):
            if not isinstance(current, dict):
                raise ValueError(
                    f"Cannot navigate path '{self.api_config.response_path}' "
                    f"- expected dict at '{key}', got {type(current)}"
                )

            if key not in current:
                raise ValueError(
                    f"Key '{key}' not found in response at path '{self.api_config.response_path}'"
                )

            current = current[key]

        if not isinstance(current, list):
            raise ValueError(
                f"Expected list at path '{self.api_config.response_path}', "
                f"got {type(current)}"
            )

        return current

    def _make_request(
        self,
        url: Optional[str] = None,
        query_params: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Make the configured API request and return the parsed JSON response.

        Sends ``api_config.method`` / ``api_config.body`` with the configured
        headers and authentication, through :meth:`_send_request` (which retries
        transient failures). A 401 is repeated once with fresh credentials when
        :meth:`_refresh_auth` has any to renew.

        Args:
            url: Override URL (used by next_url pagination). Defaults to
                base_url + endpoint.
            query_params: Override query parameters (used by pagination).
                Defaults to self.api_config.query_params.

        Returns:
            Full JSON response dictionary

        Raises:
            ApiRequestError: If the API request fails after all retries. It
                subclasses ``ValueError`` (so ``except ValueError`` still
                catches it) and carries ``status_code``/``url`` — ``status_code``
                is ``None`` for timeout/connection failures.
        """
        if url is None:
            url = urljoin(self.api_config.base_url, self.api_config.endpoint)
        if query_params is None:
            query_params = self.api_config.query_params

        request_kwargs = self._configured_request_kwargs(url, query_params)

        # Params are logged as the unencoded dict, not the prepared URL: the log
        # redaction filter matches resolved secrets verbatim, and URL-encoding
        # (e.g. '+' -> '%2B') would let one slip through.
        self.logger.debug(
            f"Making API request: {self.api_config.method} {url} "
            f"params={request_kwargs['params'] or {}}"
        )

        try:
            response = self._send_request(self.api_config.method, url, **request_kwargs)
        except ApiRequestError as error:
            if error.status_code != 401 or not self._refresh_auth():
                raise
            self.logger.info(
                "API answered 401: authenticating again and repeating the request once"
            )
            response = self._send_request(
                self.api_config.method,
                url,
                **self._configured_request_kwargs(url, query_params),
            )
        return response.json()

    def _configured_request_kwargs(
        self, url: str, query_params: Optional[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """Build the configured request's headers, params and body, with auth."""
        headers = {"Content-Type": "application/json"}
        if self.api_config.headers:
            headers.update(self.api_config.headers)
        headers.update(self._get_auth_headers())

        # Add authentication query parameters, unless the URL already carries
        # them (a next_url link that echoes the key back).
        auth_params = self._get_auth_params()
        if auth_params:
            in_url = parse_qs(urlsplit(url).query, keep_blank_values=True)
            missing = {k: v for k, v in auth_params.items() if k not in in_url}
            query_params = {**(query_params or {}), **missing}

        request_kwargs: Dict[str, Any] = {"params": query_params, "headers": headers}
        if self.api_config.body is not None:
            request_kwargs["json"] = self.api_config.body
        return request_kwargs

    def _send_request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        """Send one HTTP request, retrying transient failures.

        The transport behind :meth:`_make_request`, for adapters whose requests
        don't fit the single configured call: a different method or body per
        call, form-encoded data, another host (e.g. an OAuth2 token endpoint), or
        a non-JSON response. ``kwargs`` go to ``requests.Session.request``
        unchanged (``params``, ``json``, ``data``, ``headers``, ``stream``, ...).

        Nothing from the config is added: authentication is attached explicitly
        per call (``headers=self._get_auth_headers()``,
        ``params=self._get_auth_params()``), so credentials only reach the hosts
        an adapter sends them to.

        429, 5xx, timeouts, connection errors and incomplete responses are
        retried up to ``max_retries`` times, for every HTTP method, honouring a
        ``Retry-After`` header and, on a 429 without one, the reset time in a
        rate limit header. A request that changes state on the server is
        therefore repeated if a transient failure hides whether it succeeded.

        Returns:
            The ``requests.Response`` (2xx). Decode non-JSON bodies from
            ``response.content`` explicitly — ``response.text`` falls back to
            ISO-8859-1 when the server sends no charset.

        Raises:
            ApiRequestError: On a non-2xx response or a transport failure, after
                any retries.
        """
        try:
            response = self._http_session().request(method, url, **kwargs)
        except requests.RequestException as e:
            raise self._transport_error(e, url) from e

        if 200 <= response.status_code <= 299:
            return response

        status = response.status_code
        snippet = response_body_snippet(response)
        detail = f": {snippet}" if snippet else ""
        if status in _RETRY_STATUSES and self.api_config.max_retries:
            message = (
                f"API request failed after {self.api_config.max_retries} retries "
                f"(HTTP {status}){detail}"
            )
        else:
            message = f"API request failed with status {status}{detail}"
        raise ApiRequestError(
            message, status_code=status, url=url, response_text=response.text
        )

    def _transport_error(
        self, error: requests.RequestException, url: str
    ) -> ApiRequestError:
        """Translate a ``requests`` exception into an ``ApiRequestError``."""
        retries = self.api_config.max_retries
        if isinstance(error, requests.Timeout):
            message = (
                f"API request timed out after {retries} retries "
                f"(timeout: {self.api_config.timeout}s): {error}"
            )
        elif isinstance(error, requests.ConnectionError):
            message = f"API request failed after {retries} retries (connection error): {error}"
        elif isinstance(error, ChunkedEncodingError):
            message = f"API request failed after {retries} retries (incomplete response): {error}"
        else:
            # Invalid URL, too many redirects, etc. — not retried.
            message = f"API request failed: {error}"
        return ApiRequestError(message, url=url)

    def _http_session(self) -> requests.Session:
        """Return this pipeline's retrying session, built on first use.

        dlt's ``Client`` keeps one session per thread, so connections are
        reused across a run's requests.
        """
        client = getattr(self, "_http_client", None)
        if client is None:
            cfg = self.api_config
            client = Client(
                request_timeout=cfg.timeout,
                raise_for_status=False,
                # The retry decision is made by _is_transient (status_codes and
                # exceptions left empty) so every retried failure is logged.
                status_codes=(),
                exceptions=(),
                retry_condition=self._is_transient,
                request_max_attempts=cfg.max_retries + 1,
                # dlt waits factor * 2^n seconds; base/2 keeps the default of 2
                # at 1s, 2s, 4s.
                request_backoff_factor=cfg.retry_backoff_base / 2,
                request_max_retry_delay=_MAX_RETRY_DELAY_SECONDS,
                respect_retry_after_header=True,
            )
            self._http_client = client
        session = client.session
        adapter = self._rate_limited_adapter()
        if session.get_adapter("https://") is not adapter:
            session.mount("https://", adapter)
            session.mount("http://", adapter)
        return session

    def _rate_limited_adapter(self) -> RateLimitedHTTPAdapter:
        """Return the adapter this pipeline's requests are sent through.

        One per pipeline, mounted on each thread's session, with one limiter
        when ``rate_limit`` is set.
        """
        # Built once under a lock: two limiters would each admit the full rate.
        with _paced_adapter_guard:
            adapter = getattr(self, "_paced_adapter", None)
            if adapter is None:
                rate_limit = self.api_config.rate_limit
                limiter = (
                    RequestRateLimiter(rate_limit.requests, rate_limit.per_seconds)
                    if rate_limit is not None
                    else None
                )
                adapter = RateLimitedHTTPAdapter(limiter, pool_maxsize=_MAX_CONNECTIONS)
                self._paced_adapter = adapter
        return adapter

    def _is_transient(
        self,
        response: Optional[requests.Response],
        exception: Optional[BaseException],
    ) -> bool:
        """Retry predicate: log and return True for a retryable failure."""
        if exception is not None:
            if not isinstance(exception, _RETRY_EXCEPTIONS):
                return False
            if isinstance(exception, requests.Timeout):
                self.logger.info(
                    f"Request timeout after {self.api_config.timeout}s: {exception}"
                )
            else:
                self.logger.warning(f"Transient request failure: {exception}")
            return True

        if response is None or response.status_code not in _RETRY_STATUSES:
            return False
        request = response.request
        # Query string dropped: it may carry a credential.
        url = urlsplit(response.url or "")._replace(query="").geturl()
        method = request.method if request is not None else ""
        self.logger.debug(
            f"HTTP {response.status_code} ({response.reason}) from {method} {url}: "
            "transient error"
        )
        return True

    # ------------------------------------------------------------------
    # Pagination
    # ------------------------------------------------------------------

    @staticmethod
    def _resolve_json_path(data: Any, path: str) -> Any:
        """Navigate a JSON object using dot-notation path.

        Args:
            data: Parsed JSON (dict/list).
            path: Dot-separated path, e.g. ``"meta.next_cursor"``.

        Returns:
            The value at the path, or None if any segment is missing.
        """
        current = data
        for key in path.split("."):
            if not isinstance(current, dict) or key not in current:
                return None
            current = current[key]
        return current

    def _fetch_all_pages(self) -> Iterator[dict]:
        """Yield records across all pages.

        Reads ``self.api_config.pagination`` to determine the strategy:

        - **offset**: Sends ``offset_param`` and ``limit_param`` query params.
          Increments offset by ``limit`` each page. Stops when a page returns
          fewer items than ``limit``, or ``total_path`` is exhausted.
        - **page**: Sends ``page_param`` and ``page_size_param``. Increments
          page number each iteration. Same stop conditions as offset.
        - **cursor**: Reads the next cursor from ``cursor_path`` in the response
          and sends it as ``cursor_param``. Stops when cursor is null/empty.
        - **next_url**: Reads the next URL from ``next_url_path``. Stops when
          the URL is null/empty.

        All strategies additionally honour an optional ``stop_path`` (with
        optional ``stop_value``) — an explicit end-of-pagination flag in the
        response, for APIs that keep returning a cursor/URL past the last page.
        See :meth:`_should_stop_pagination`.
        """
        cfg = self.api_config.pagination
        ptype = cfg["type"]
        max_pages = cfg.get("max_pages", 10_000)
        page_delay = self.api_config.page_delay

        if ptype == "offset":
            yield from self._paginate_offset(cfg, max_pages, page_delay)
        elif ptype == "page":
            yield from self._paginate_page(cfg, max_pages, page_delay)
        elif ptype == "cursor":
            yield from self._paginate_cursor(cfg, max_pages, page_delay)
        elif ptype == "next_url":
            yield from self._paginate_next_url(cfg, max_pages, page_delay)

    def _paginate_offset(
        self, cfg: dict, max_pages: int, page_delay: float
    ) -> Iterator[dict]:
        limit = int(cfg["limit"])
        offset_param = cfg.get("offset_param", "offset")
        limit_param = cfg.get("limit_param", "limit")
        total_path = cfg.get("total_path")
        offset = int(cfg.get("start_offset", 0))

        base_params = dict(self.api_config.query_params or {})

        for page_num in range(max_pages):
            params = {**base_params, offset_param: offset, limit_param: limit}
            response = self._make_request(query_params=params)
            records = self._extract_data_from_response(response)

            if not records:
                break
            yield from records

            # Advance by the actual page size, not the requested limit. A server
            # that caps the page size below `limit` still returns a short (but
            # non-empty) page, which is NOT the last page — advancing by `limit`
            # would skip records, and stopping on a short page would truncate.
            # Terminate only on an empty page or once the reported total is reached.
            offset += len(records)
            self.logger.debug(
                f"Page {page_num + 1}: {len(records)} records (next offset={offset})"
            )

            if self._should_stop_pagination(response, cfg):
                break

            if total_path:
                total = self._resolve_json_path(response, total_path)
                if total is not None and offset >= int(total):
                    break

            if page_delay:
                time.sleep(page_delay)
        else:
            self._warn_page_cap_reached(max_pages)

    def _paginate_page(
        self, cfg: dict, max_pages: int, page_delay: float
    ) -> Iterator[dict]:
        limit = int(cfg["limit"])
        page_param = cfg.get("page_param", "page")
        page_size_param = cfg.get("page_size_param", "page_size")
        total_path = cfg.get("total_path")
        page = int(cfg.get("start_page", 1))

        base_params = dict(self.api_config.query_params or {})

        for page_num in range(max_pages):
            params = {**base_params, page_param: page, page_size_param: limit}
            response = self._make_request(query_params=params)
            records = self._extract_data_from_response(response)

            if not records:
                break
            yield from records
            self.logger.debug(
                f"Page {page_num + 1}: {len(records)} records (page={page})"
            )

            if self._should_stop_pagination(response, cfg):
                break

            if total_path:
                total = self._resolve_json_path(response, total_path)
                if total is not None and page * limit >= int(total):
                    break

            if len(records) < limit:
                break

            page += 1
            if page_delay:
                time.sleep(page_delay)
        else:
            self._warn_page_cap_reached(max_pages)

    def _paginate_cursor(
        self, cfg: dict, max_pages: int, page_delay: float
    ) -> Iterator[dict]:
        cursor_param = cfg.get("cursor_param", "cursor")
        cursor_path = cfg["cursor_path"]
        limit = cfg.get("limit")
        limit_param = cfg.get("limit_param", "limit")

        base_params = dict(self.api_config.query_params or {})
        cursor: Optional[str] = None

        for page_num in range(max_pages):
            params = {**base_params}
            if limit:
                params[limit_param] = int(limit)
            if cursor:
                params[cursor_param] = cursor

            response = self._make_request(query_params=params)
            records = self._extract_data_from_response(response)

            if records:
                yield from records
            self.logger.debug(f"Page {page_num + 1}: {len(records)} records")

            if self._should_stop_pagination(response, cfg):
                break
            cursor = self._resolve_json_path(response, cursor_path)
            if not cursor:
                break
            if page_delay:
                time.sleep(page_delay)
        else:
            self._warn_page_cap_reached(max_pages)

    def _paginate_next_url(
        self, cfg: dict, max_pages: int, page_delay: float
    ) -> Iterator[dict]:
        next_url_path = cfg["next_url_path"]
        next_url: Optional[str] = None

        for page_num in range(max_pages):
            if next_url:
                response = self._make_request(url=next_url, query_params={})
            else:
                response = self._make_request()

            records = self._extract_data_from_response(response)
            if records:
                yield from records
            self.logger.debug(f"Page {page_num + 1}: {len(records)} records")

            if self._should_stop_pagination(response, cfg):
                break
            next_url = self._resolve_json_path(response, next_url_path)
            if not next_url:
                break
            if page_delay:
                time.sleep(page_delay)
        else:
            self._warn_page_cap_reached(max_pages)

    def _should_stop_pagination(self, response: Any, cfg: dict) -> bool:
        """Return True when the response signals the last page via ``stop_path``.

        Some APIs keep returning a next cursor/URL even on the final page and
        instead flag completion in a separate field, which would otherwise loop
        until the ``max_pages`` cap. ``stop_path`` is a dot-path to that field;
        pagination stops after the current page (its records are still yielded)
        when:

        - ``stop_value`` is set and the value at ``stop_path`` equals it — e.g.
          ``has_more: false`` via ``stop_path: has_more, stop_value: false``; or
        - ``stop_value`` is omitted and the value at ``stop_path`` is truthy —
          e.g. ``is_last: true`` via ``stop_path: is_last``.

        No ``stop_path`` configured → never stops early (returns False), so the
        strategy's own stop condition (empty page, exhausted cursor/URL) applies.
        """
        stop_path = cfg.get("stop_path")
        if not stop_path:
            return False
        value = self._resolve_json_path(response, stop_path)
        if "stop_value" in cfg:
            return value == cfg["stop_value"]
        return bool(value)

    def _warn_page_cap_reached(self, max_pages: int) -> None:
        """Warn that pagination stopped at the ``max_pages`` cap.

        Reaching the cap means the natural stop condition (empty page, exhausted
        cursor, reported total) never fired, so the result is very likely
        truncated. Surface it instead of silently returning a partial dataset;
        raise ``pagination.max_pages`` if the source legitimately has more pages.
        """
        self.logger.warning(
            f"Pagination stopped at the max_pages cap ({max_pages}) without "
            "reaching a natural end — results are likely truncated. Increase "
            "pagination.max_pages if the source has more pages."
        )

    def fetch_data(self) -> list:
        """Fetch data from API endpoint.

        Returns:
            List of records from API

        Raises:
            ValueError: If API request fails
        """
        # Make request and get full response
        response_data = self._make_request()

        # Extract data from response
        data = self._extract_data_from_response(response_data)

        self.logger.debug(f"Successfully fetched {len(data)} records from API")
        return data

    # ------------------------------------------------------------------
    # Incremental loading
    # ------------------------------------------------------------------

    _INCREMENTAL_VALUE_PLACEHOLDER = "{incremental_value}"
    _INCREMENTAL_COLUMN_PLACEHOLDER = "{incremental_column}"

    def _resolve_incremental_value(self) -> Optional[Any]:
        """Resolve the incremental cursor for this run.

        Resolution order (highest priority first):

        1. ``start_value_override`` — a backfill override from the CLI
           (``--start-value-override``) or config; forces a re-read from a
           chosen point regardless of what's already loaded.
        2. The maximum already-loaded value of ``incremental_column`` in the
           destination table (the tracked high-water mark).
        3. ``initial_value`` — the seed for the first run (empty/absent table).

        Returns ``None`` when none of these is available. This mirrors the
        ``database`` source: the warehouse is the source of truth for the
        high-water mark, so a missed or failed run is caught up on the next
        run with no gaps and no duplicates.
        """
        if self.api_config.start_value_override:
            return self.api_config.start_value_override

        watermark = read_destination_watermark(
            self.destination,
            self.destination_database,
            self.pipeline.dataset_name,
            self.table_name,
            self.api_config.incremental_column,
        )
        if watermark is None:
            watermark = self.api_config.initial_value
        return watermark

    def _apply_incremental_filter(self) -> None:
        """Substitute the incremental cursor into ``query_params``.

        When ``incremental`` is enabled, resolves the watermark (max loaded
        value of ``incremental_column``, or ``initial_value`` on the first run)
        and substitutes it into ``query_params`` wherever the
        ``{incremental_value}`` / ``{incremental_column}`` placeholders appear.
        This is how the resolved cursor is pushed into the request so the API
        only returns new rows (e.g. an ``updated_since`` filter param).

        Raises:
            ValueError: If incremental is enabled but no ``query_params`` value
                references ``{incremental_value}`` — without a placeholder the
                cursor cannot be applied and the source would silently re-fetch
                everything.
        """
        if not self.api_config.incremental:
            return

        column = self.api_config.incremental_column  # required by BaseConfig
        params = self.api_config.query_params or {}

        def _has_value_placeholder(value: Any) -> bool:
            return (
                isinstance(value, str) and self._INCREMENTAL_VALUE_PLACEHOLDER in value
            )

        if not any(_has_value_placeholder(v) for v in params.values()):
            raise ValueError(
                "incremental is enabled but no query parameter references "
                f"'{self._INCREMENTAL_VALUE_PLACEHOLDER}'. Add a placeholder so "
                "the resolved cursor can filter the request, e.g.:\n"
                "  query_params:\n"
                f'    updated_since: "{self._INCREMENTAL_VALUE_PLACEHOLDER}"\n'
                "(incremental_column names the column whose max value seeds the "
                "cursor from the destination.)"
            )

        value = self._resolve_incremental_value()

        if value is None:
            # First run with no initial_value and no prior data: drop the
            # placeholder params so the request loads the full response rather
            # than sending a literal '{incremental_value}' to the API.
            self.api_config.query_params = {
                k: v for k, v in params.items() if not _has_value_placeholder(v)
            }
            self.logger.info(
                "Incremental enabled but no watermark yet (no prior data and no "
                "initial_value) — loading the full response this run."
            )
            return

        def _substitute(v: Any) -> Any:
            if isinstance(v, str) and (
                self._INCREMENTAL_VALUE_PLACEHOLDER in v
                or self._INCREMENTAL_COLUMN_PLACEHOLDER in v
            ):
                return v.format(incremental_value=value, incremental_column=column)
            return v

        self.api_config.query_params = {k: _substitute(v) for k, v in params.items()}
        self.logger.info(
            f"Incremental loading: {column} cursor = {value} "
            f"(substituted into query params)"
        )

    def _uses_default_fetch_path(self) -> bool:
        """Whether this pipeline relies on the base request-building path.

        The ``{incremental_value}`` placeholder filter only makes sense for the
        default fetch path (base ``fetch_data`` / pagination). A subclass that
        overrides ``fetch_data`` builds its own request and manages incremental
        loading itself (e.g. date-window APIs that compute start/end periods
        from the destination watermark), so the base filter must not be imposed
        on it — doing so would raise on a perfectly valid subclass that simply
        doesn't use the placeholder mechanism.
        """
        return type(self).fetch_data is BaseApiPipeline.fetch_data

    def extract_data(self) -> Iterable[Tuple[Any, str]]:
        """Extract data from API.

        This is the main method called by BasePipeline.run().
        When pagination is configured, yields records lazily across pages
        so dlt can process them incrementally without loading all pages
        into memory. When ``incremental`` is configured and this pipeline uses
        the default fetch path, the resolved cursor is substituted into
        ``query_params`` before any request is made. Subclasses that override
        ``fetch_data`` manage incremental loading themselves and are left
        untouched.

        Returns:
            List of tuples containing (dlt.resource, description)
        """
        if self._uses_default_fetch_path():
            self._apply_incremental_filter()

        data: Iterable[Any]
        if self.api_config.pagination:
            data = self._fetch_all_pages()
        else:
            data = self.fetch_data()

        # Create a dlt resource with the fetched data
        # max_table_nesting=0 prevents normalization into subtables, stores nested data as JSON
        # max_table_nesting>0 creates child tables for nested structures
        resource = dlt.resource(
            data,
            name=self.table_name,
            max_table_nesting=self.api_config.max_table_nesting,
        )

        # Create a description for the table
        description = f"Data from {self.api_config.base_url}{self.api_config.endpoint}"

        return [(resource, description)]
