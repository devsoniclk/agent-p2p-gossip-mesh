"""Unit tests for Click CLI interface."""

import json
from click.testing import CliRunner
from agent_p2p_mesh.cli import main


def test_cli_status() -> None:
    runner = CliRunner()
    result = runner.invoke(main, ["status"])
    assert result.exit_code == 0
    assert "Agent P2P Mesh - Node Status" in result.output

    # JSON output
    json_result = runner.invoke(main, ["status", "--json-out"])
    assert json_result.exit_code == 0
    data = json.loads(json_result.output)
    assert "node_id" in data
    assert "seq_counter" in data


def test_cli_peers() -> None:
    runner = CliRunner()
    result = runner.invoke(main, ["peers"])
    assert result.exit_code == 0
    assert "Connected Swarm Peers" in result.output


def test_cli_simulate() -> None:
    runner = CliRunner()
    result = runner.invoke(main, ["simulate", "--nodes", "5", "--messages", "2"])
    assert result.exit_code == 0
    assert "Swarm Simulation Results" in result.output
    assert "100%" in result.output


def test_cli_benchmark() -> None:
    runner = CliRunner()
    result = runner.invoke(main, ["benchmark", "--iterations", "100"])
    assert result.exit_code == 0
    assert "Throughput Benchmarks" in result.output
