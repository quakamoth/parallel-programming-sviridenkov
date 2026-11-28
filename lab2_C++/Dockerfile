# Сборка и прогон вашего решения.
#   docker build -t pp-lab-lab2 .
#   docker run --rm pp-lab-lab2 info
# Команда передаётся аргументом: ENTRYPOINT уже равен harness.
FROM ubuntu:24.04

RUN apt-get update && apt-get install -y --no-install-recommends \
        g++-14 cmake ninja-build ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV CXX=g++-14 CC=gcc-14

WORKDIR /src
COPY . .
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo \
 && cmake --build build \
 && ctest --test-dir build --output-on-failure

ENV PATH="/src/build:${PATH}"
ENTRYPOINT ["harness"]
CMD ["info"]
