{
  description = "YMH421 Elliptic++: Spark, Kafka (KRaft) ve Python geliştirme ortamı";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      devShells = forAllSystems (pkgs:
        let
          python = pkgs.python313; # Dockerfile ile birebir hizalamak için python312 yapılabilir
          jdk = pkgs.jdk17_headless;
          kafka = pkgs.apacheKafka;

          kafka-up = pkgs.writeShellScriptBin "kafka-up" ''
            set -euo pipefail
            STATE_DIR="$PWD/.kafka"
            DATA_DIR="$STATE_DIR/data"
            CFG="$STATE_DIR/server.properties"
            PID_FILE="$STATE_DIR/kafka.pid"
            export LOG_DIR="$STATE_DIR/logs"
            export JAVA_HOME="${jdk}"
            export PATH="${kafka}/bin:${jdk}/bin:${pkgs.coreutils}/bin:${pkgs.procps}/bin:$PATH"

            mkdir -p "$DATA_DIR" "$LOG_DIR"

            if [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null; then
              echo "Kafka zaten çalışıyor (pid $(cat "$PID_FILE")) -> localhost:9092"
              exit 0
            fi

            cat > "$CFG" <<EOF
            process.roles=broker,controller
            node.id=1
            controller.quorum.voters=1@127.0.0.1:9093
            listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093
            advertised.listeners=PLAINTEXT://localhost:9092
            controller.listener.names=CONTROLLER
            inter.broker.listener.name=PLAINTEXT
            listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
            offsets.topic.replication.factor=1
            transaction.state.log.replication.factor=1
            transaction.state.log.min.isr=1
            group.initial.rebalance.delay.ms=0
            num.partitions=3
            log.dirs=$DATA_DIR
            EOF

            if [ ! -f "$DATA_DIR/meta.properties" ]; then
              UUID="$(kafka-storage.sh random-uuid)"
              kafka-storage.sh format --ignore-formatted -t "$UUID" -c "$CFG"
            fi

            nohup kafka-server-start.sh "$CFG" > "$STATE_DIR/server.log" 2>&1 &
            echo $! > "$PID_FILE"

            for _ in $(seq 1 30); do
              if kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
                echo "Kafka hazır (pid $(cat "$PID_FILE")) -> localhost:9092"
                exit 0
              fi
              sleep 1
            done

            echo "Kafka 30 sn içinde ayağa kalkmadı. Log: $STATE_DIR/server.log" >&2
            exit 1
          '';

          kafka-down = pkgs.writeShellScriptBin "kafka-down" ''
            set -euo pipefail
            PID_FILE="$PWD/.kafka/kafka.pid"
            if [ -f "$PID_FILE" ]; then
              PID="$(cat "$PID_FILE")"
              if kill -0 "$PID" 2>/dev/null; then
                kill "$PID"
                for _ in $(seq 1 15); do
                  kill -0 "$PID" 2>/dev/null || break
                  sleep 1
                done
                kill -9 "$PID" 2>/dev/null || true
                echo "Kafka durduruldu (pid $PID)"
              fi
              rm -f "$PID_FILE"
            else
              echo "Çalışan Kafka PID bulunamadı."
            fi
          '';

          kafka-reset = pkgs.writeShellScriptBin "kafka-reset" ''
            set -euo pipefail
            ${kafka-down}/bin/kafka-down
            rm -rf "$PWD/.kafka"
            echo ".kafka dizini temizlendi."
          '';
        in
        {
          default = pkgs.mkShell {
            packages = [
              python
              jdk
              kafka
              pkgs.curl
              pkgs.procps
              kafka-up
              kafka-down
              kafka-reset
            ];

            shellHook = ''
              export JAVA_HOME="${jdk}"
              export LD_LIBRARY_PATH="${pkgs.lib.makeLibraryPath [ pkgs.stdenv.cc.cc.lib pkgs.zlib ]}''${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
              export KAFKA_BOOTSTRAP="localhost:9092"
              export KAFKA_TOPIC="btc-tx"
              export SPARK_DRIVER_MEMORY="''${SPARK_DRIVER_MEMORY:-6g}"

              if [ -d "$PWD/.venv" ]; then
                source "$PWD/.venv/bin/activate"
                export PYSPARK_PYTHON="$PWD/.venv/bin/python"
              fi

              echo "YMH421 dev shell hazır | Java: $(java -version 2>&1 | head -n1) | Kafka: kafka-up / kafka-down"
            '';
          };
        });
    };
}