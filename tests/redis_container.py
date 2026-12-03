"""Run end-to-end HTTP tests against Redis in Docker or Podman."""

import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import http.client
import json
import os
from pathlib import Path
import selectors
import shutil
import socket
import subprocess
import tempfile
import time
import unittest
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
IMAGE = os.environ.get("SRH_TEST_REDIS_IMAGE", "docker.io/library/redis:7.4")
PASSWORD = "integration-test-password"


def reserve_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for_redis(host, port):
    deadline = time.monotonic() + 15
    auth = f"*2\r\n$4\r\nAUTH\r\n${len(PASSWORD)}\r\n{PASSWORD}\r\n".encode()
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1) as sock:
                sock.settimeout(1)
                sock.sendall(auth)
                if sock.makefile("rb").readline() == b"+OK\r\n":
                    return
        except OSError:
            pass
        time.sleep(0.2)
    raise RuntimeError(f"Redis failed to become ready on {host}:{port}")


@contextmanager
def run_proxy(binary, **settings):
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("SRH_") and key not in ("PORT", "TOKEN_RESOLUTION_FILE_PATH")
    }
    environment.update(settings)
    process = subprocess.Popen(
        [binary], cwd=ROOT, env=environment, stderr=subprocess.PIPE, text=True
    )
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stderr, selectors.EVENT_READ)
            if not selector.select(10):
                raise RuntimeError("The proxy did not report its listening address")
            startup = process.stderr.readline().strip()
        if not startup.startswith("Listening on "):
            raise RuntimeError(f"Proxy startup failed: {startup}")
        yield int(startup.rsplit(":", 1)[1])
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.communicate()


class RedisContainerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        stack = ExitStack()
        cls.addClassCleanup(stack.close)
        cls.runtime = os.environ.get("SRH_TEST_CONTAINER_RUNTIME") or (
            shutil.which("docker") or shutil.which("podman")
        )
        if not cls.runtime:
            raise RuntimeError("Install Docker or Podman to run the Redis container tests")
        binary = Path(
            os.environ.get("SRH_TEST_BINARY", ROOT / "target/debug/copper-relay")
        ).resolve()
        if not binary.is_file():
            raise RuntimeError("Run cargo build --locked before starting the integration suite")

        cls.container = f"srh-integration-{uuid4().hex[:12]}"
        # Pin a specific host port so Docker keeps the same mapping across stop/start.
        cls.redis_port = reserve_port()
        subprocess.run(
            [
                cls.runtime, "run", "--detach", "--name", cls.container,
                "--publish", f"127.0.0.1:{cls.redis_port}:6379", IMAGE,
                "redis-server", "--save", "", "--appendonly", "no",
                "--requirepass", PASSWORD,
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        stack.callback(
            subprocess.run,
            [cls.runtime, "rm", "--force", "--volumes", cls.container],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        wait_for_redis("127.0.0.1", cls.redis_port)
        cls.redis_url = f"redis://:{PASSWORD}@127.0.0.1:{cls.redis_port}"
        cls.http_port = stack.enter_context(
            run_proxy(
                binary,
                SRH_MODE="env",
                SRH_TOKEN="test",
                SRH_CONNECTION_STRING=cls.redis_url,
                SRH_MAX_CONNECTIONS="1",
                SRH_PORT="0",
            )
        )

        directory = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="srh-integration-")))
        config = directory / "tokens.json"
        first = {
            "srh_id": "first",
            "connection_string": cls.redis_url + "/1",
            "max_connections": 1,
        }
        config.write_text(
            json.dumps({
                "first": first,
                "alias": first,
                "second": {"srh_id": "second", "connection_string": cls.redis_url + "/2"},
            }),
            encoding="utf-8",
        )
        cls.file_port = stack.enter_context(
            run_proxy(binary, SRH_MODE="file", TOKEN_RESOLUTION_FILE_PATH=str(config), PORT="0")
        )

    def request(
        self, path="/", command=None, *, token="test", content_type="application/json",
        encode=False, port=None, method=None, response_format=None,
    ):
        headers = {}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        if content_type is not None:
            headers["Content-Type"] = content_type
        if encode:
            headers["Upstash-Encoding"] = "base64"
        if response_format is not None:
            headers["Upstash-Response-Format"] = response_format

        connection = http.client.HTTPConnection("127.0.0.1", port or self.http_port, timeout=12)
        try:
            method = method or ("GET" if command is None else "POST")
            body = command
            if command is not None and not isinstance(command, bytes):
                body = json.dumps(command)
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            response_type = response.getheader("content-type")
            if method == "HEAD" or response_type == "application/octet-stream":
                return response.status, response.read()
            self.assertEqual(response_type, "application/json")
            return response.status, json.load(response)
        finally:
            connection.close()

    def test_http_routing_and_validation(self):
        self.assertEqual(self.request(), (200, "Welcome to Serverless Redis HTTP!"))
        self.assertEqual(self.request("/invalid")[0], 400)
        self.assertEqual(self.request("/PING", method="PATCH")[0], 405)
        self.assertEqual(self.request("/pipeline")[0], 405)
        self.assertEqual(self.request("/?token=test", ["PING"], token=None)[0], 401)
        self.assertEqual(self.request(command=["PING"], token="invalid")[0], 401)
        self.assertEqual(self.request(command=["PING"], content_type="text/plain"), (200, {"result": "PONG"}))
        self.assertEqual(self.request(command=b"{", encode=True)[0], 400)
        self.assertEqual(self.request(command={"command": "PING"})[0], 400)
        self.assertEqual(self.request("/pipeline", [["PING"], "PING"])[0], 400)

    def test_path_commands_binary_bodies_and_resp2(self):
        self.assertEqual(self.request("/PING?_token=test", token=None), (200, {"result": "PONG"}))
        self.assertEqual(
            self.request("/SET/path%2Fkey?EX=30&NX", b"\x00\xff", method="PUT", response_format="resp2"),
            (200, b"+OK\r\n"),
        )
        self.assertEqual(
            self.request("/GET/path%2Fkey", response_format="resp2"),
            (200, b"$2\r\n\x00\xff\r\n"),
        )
        self.assertEqual(self.request("/GET/path%2Fkey", method="HEAD"), (200, b""))
        self.assertEqual(self.request("/GET/path%2Fkey", encode=True), (200, {"result": "AP8="}))
        self.assertEqual(self.request("/GET/path%2Fkey", response_format="resp2", encode=True)[0], 400)
        self.assertEqual(
            self.request("/multi-exec", [["GET", "missing"]], response_format="resp2"),
            (200, [{"result": None}]),
        )

    def test_commands_and_response_encoding(self):
        self.assertEqual(self.request(command=["PING"]), (200, {"result": "PONG"}))
        self.assertEqual(self.request(command=["SET", "number", 12], encode=True), (200, {"result": "OK"}))
        self.assertEqual(self.request(command=["SET", "literal-ok", "OK"]), (200, {"result": "OK"}))
        self.assertEqual(self.request(command=["GET", "literal-ok"], encode=True), (200, {"result": "T0s="}))
        self.assertEqual(self.request(command=["GET", "number"], encode=True), (200, {"result": "MTI="}))
        self.assertEqual(self.request(command=["GET", "missing"]), (200, {"result": None}))
        encoded = base64.b64encode(b"\x00\xff").decode()
        self.assertEqual(
            self.request(command=["EVAL", "return {{string.char(0,255), 42, false}}", 0], encode=True),
            (200, {"result": [[encoded, 42, None]]}),
        )
        status, response = self.request(command=["HGET", "number", "field"], encode=True)
        self.assertEqual(status, 400)
        self.assertTrue(response["error"].startswith("WRONGTYPE"))

    def test_pipeline_order_and_individual_errors(self):
        self.assertEqual(self.request("/pipeline", []), (200, []))
        status, batch = self.request(
            "/pipeline",
            [["SET", "pipeline", 12], ["INCR", "pipeline"], ["HGET", "pipeline", "field"],
             ["GET", "pipeline"], ["GET", "missing"]],
            encode=True,
        )
        self.assertEqual(status, 200)
        self.assertEqual(batch[:2], [{"result": "OK"}, {"result": 13}])
        self.assertTrue(batch[2]["error"].startswith("WRONGTYPE"))
        self.assertEqual(batch[3:], [{"result": "MTM="}, {"result": None}])

    def test_transaction_errors_and_rollback(self):
        self.assertEqual(self.request("/multi-exec", []), (200, []))
        self.assertEqual(
            self.request("/multi-exec", [["SET", "transaction", "x"], ["GET", "transaction"]]),
            (200, [{"result": "OK"}, {"result": "x"}]),
        )
        status, batch = self.request(
            "/multi-exec", [["HGET", "transaction", "field"], ["GET", "transaction"]], encode=True
        )
        self.assertEqual(status, 200)
        self.assertTrue(batch[0]["error"].startswith("WRONGTYPE"))
        self.assertEqual(batch[1], {"result": "eA=="})

        status, response = self.request("/multi-exec", [["SET", "rolled_back", "yes"], ["GET"]])
        self.assertEqual(status, 400)
        self.assertTrue(response["error"].startswith("EXECABORT"))
        self.assertEqual(self.request(command=["GET", "rolled_back"]), (200, {"result": None}))

        status, response = self.request("/multi-exec", [["SET", "rolled_back", "yes"], ["EXEC"]])
        self.assertEqual(status, 400)
        self.assertIn("unsupported", response["error"])
        self.assertEqual(self.request(command=["GET", "rolled_back"]), (200, {"result": None}))

    def test_concurrent_transactions_keep_exclusive_connections(self):
        def increment(_):
            status, replies = self.request("/multi-exec", [["INCR", "counter"], ["GET", "counter"]])
            self.assertEqual(status, 200)
            self.assertEqual(replies[1]["result"], str(replies[0]["result"]))
            return replies[0]["result"]

        with ThreadPoolExecutor(max_workers=10) as workers:
            self.assertEqual(sorted(workers.map(increment, range(30))), list(range(1, 31)))

    def test_connection_state_does_not_leak_between_requests(self):
        self.assertEqual(self.request(command=["SET", "session-key", "original"]), (200, {"result": "OK"}))
        self.assertEqual(self.request(command=["SELECT", 1]), (200, {"result": "OK"}))
        self.assertEqual(self.request(command=["GET", "session-key"]), (200, {"result": "original"}))
        self.assertEqual(self.request(command=["MULTI"]), (200, {"result": "OK"}))
        self.assertEqual(self.request(command=["PING"]), (200, {"result": "PONG"}))

    def test_file_mode_routes_and_isolates_databases(self):
        self.assertEqual(
            self.request(command=["SET", "file-key", "isolated"], token="first", port=self.file_port),
            (200, {"result": "OK"}),
        )
        for token, value in (("first", "isolated"), ("alias", "isolated"), ("second", None)):
            with self.subTest(token=token):
                self.assertEqual(
                    self.request(command=["GET", "file-key"], token=token, port=self.file_port),
                    (200, {"result": value}),
                )

    def test_recovers_from_redis_restart(self):
        self.assertEqual(self.request(command=["PING"]), (200, {"result": "PONG"}))
        subprocess.run([self.runtime, "stop", self.container], check=True, stdout=subprocess.DEVNULL)
        try:
            self.assertEqual(self.request(command=["PING"])[0], 500)
            self.assertEqual(self.request("/pipeline", []), (200, []))
        finally:
            subprocess.run([self.runtime, "start", self.container], check=True, stdout=subprocess.DEVNULL)
            wait_for_redis("127.0.0.1", self.redis_port)
        self.assertEqual(self.request(command=["PING"]), (200, {"result": "PONG"}))


if __name__ == "__main__":
    unittest.main(verbosity=2)
