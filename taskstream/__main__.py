from .client import Client
from .fixtures import ORIGIN, scenario


def main():
    for mode in ("clean", "recovered", "poll"):
        transport = scenario(mode)
        task = Client(transport, ORIGIN).send("Forecast")
        result = "".join(p["text"] for p in task.artifacts["summary"])
        print(f"{mode:10} {task.state} | {result} | {len(transport.calls)} requests")


if __name__ == "__main__":
    main()
