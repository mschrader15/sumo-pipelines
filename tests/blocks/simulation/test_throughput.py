import pytest
from omegaconf import OmegaConf

from sumo_pipelines.pipe_handlers import load_function


def test_score_throughput_counts_arrivals_in_the_analysis_window(tmp_path):
    path = tmp_path / "tripinfo.xml"
    path.write_text(
        """<tripinfos>
    <tripinfo id="warmup" depart="0.00" arrival="59.99" vaporized=""/>
    <tripinfo id="at_start" depart="10.00" arrival="60.00" vaporized=""/>
    <tripinfo id="in_window" depart="61.00" arrival="119.99" vaporized=""/>
    <tripinfo id="at_end" depart="110.00" arrival="120.00" vaporized=""/>
    <tripinfo id="removed" depart="70.00" arrival="75.00" vaporized="collision"/>
    <tripinfo id="unfinished" depart="90.00" arrival="-1.00" vaporized="end"/>
    <personinfo id="pedestrian"><walk arrival="90.00"/></personinfo>
</tripinfos>""",
        encoding="utf-8",
    )
    settings = OmegaConf.create(
        {
            "Blocks": {
                "TripInfoThroughput": {
                    "input_file": str(path),
                    "start_time": 60,
                    "end_time": 120,
                    "val": "???",
                },
            },
        },
    )

    load_function("simulation.score_throughput")(
        settings.Blocks.TripInfoThroughput, settings
    )

    assert settings.Blocks.TripInfoThroughput.val == 120


@pytest.mark.parametrize(("start_time", "end_time"), [(60, 60), (120, 60), (-10, 60)])
def test_score_throughput_requires_a_positive_window(tmp_path, start_time, end_time):
    config = OmegaConf.create(
        {
            "input_file": str(tmp_path / "tripinfo.xml"),
            "start_time": start_time,
            "end_time": end_time,
        },
    )

    with pytest.raises(ValueError, match="start_time"):
        load_function("simulation.score_throughput")(config)
