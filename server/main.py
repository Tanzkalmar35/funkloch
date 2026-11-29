import logging

from server.endpoint.endpoint import ServerSocketEndpoint


def main():
    logging.basicConfig(
        format="[%(levelname)-.1s] %(name)s: %(message)s", level=logging.DEBUG
    )
    endpoint = ServerSocketEndpoint("127.0.0.1", 5000)
    try:
        endpoint.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        endpoint.close()


if __name__ == "__main__":
    main()

