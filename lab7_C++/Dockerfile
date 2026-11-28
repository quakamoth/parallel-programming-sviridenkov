# Сборка, CTest и запуск лабораторной №7.
#   docker build -t pp-lab7 .
#   docker run --rm pp-lab7 info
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
