"""Tests for Rules F, G, L, M, and N, `cstar.roms.precheck.check_gpu_features`,
`check_gpu_array_sizes`, `check_gpu_tracer_count`, `check_gpu_record_sizes`, and
`check_gpu_restart_size`.

Rule F mirrors the GPU model's start-up checks of the namelist, one guard per era:
v0.1.3-beta's ``src/host/feature_guard.F90`` (sixteen switches stop the run, five
more only warn) and 0.2.0's ``src/host/cpu_only_groups.F90`` with its namelist
readers (switches and values stop the run), and 0.3.1's, which adds the
ucla-roms 0.18.0 setting it reads but does not implement (parabolic splines). The tables below restate upstream's
calls as literals, so that a drift in the module's data shows up as a failing test.
"""

import warnings
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import xarray as xr

from cstar.roms.namelist import (
    RomsGpuNamelistV0_2_0,
    RomsGpuNamelistV0_3_1,
    RomsNamelistV0_5_0,
    RomsNamelistV0_11_0,
    RomsNamelistV0_18_0,
)
from cstar.roms.precheck import (
    _GPU_ARRAY_SIZES,
    _GPU_MARBL_DIAGNOSTICS,
    _GPU_STOP_SWITCHES_V0_1_3,
    _GPU_STOP_SWITCHES_V0_2_0,
    _GPU_VALUE_STOPS_V0_2_0,
    _GPU_VALUE_STOPS_V0_3_1,
    _GPU_WARN_SWITCHES_V0_1_3,
    GPU_MAX_RECORD_VARIABLES,
    NamelistConsistencyError,
    _gpu_guard,
    check_gpu_array_sizes,
    check_gpu_features,
    check_gpu_record_sizes,
    check_gpu_restart_size,
    check_gpu_tracer_count,
    gpu_passive_tracers,
    gpu_records,
)

FIXTURES = Path(__file__).parent / "fixtures"
V0_5_0_NAMELIST = FIXTURES / "example_namelist_v0_5_0.nml"
V0_11_0_NAMELIST = FIXTURES / "example_namelist_v0_11_0.nml"
V0_17_0_NAMELIST = FIXTURES / "example_namelist_v0_17_0.nml"

# The schema of the GPU release that has each guard.
V0_1_3 = RomsNamelistV0_11_0
V0_2_0 = RomsGpuNamelistV0_2_0
V0_3_1 = RomsGpuNamelistV0_3_1

# (group, key, what, gate) for each `need_off` call, in upstream's order. The gate is
# the `(group, key)` of the `is_true` around the call, or None.
STOP = [
    ("river_frc_settings", "river_analytical", "analytical river forcing",
     ("river_frc_settings", "river_source")),
    ("pipe_frc_settings", "pipe_source", "pipe (point source) forcing", None),
    ("cdr_output_settings", "cdr_monthly_averages", "monthly CDR averages",
     ("cdr_output_settings", "do_cdr_output")),
    ("cdr_tracer_output_settings", "do_cdr_tracer_output", "CDR tracer output", None),
    ("cdr_gas_exch_output_settings", "cdr_gas_monthly_averages",
     "monthly CDR gas-exchange averages",
     ("cdr_gas_exch_output_settings", "do_cdr_gas_exch_output")),
    ("cdr_lite_output_settings", "cdr_lite_monthly_averages",
     "monthly CDR_LITE averages", ("cdr_lite_output_settings", "do_cdr_lite_output")),
    ("zslice_settings", "do_zslice", "z-slice output", None),
    ("particles_settings", "floats", "particles (floats)", None),
    ("frc_output_settings", "wrt_frc", "forcing output", None),
    ("surf_flx_output_settings", "wrt_smflx", "surface momentum flux output", None),
    ("surf_flx_output_settings", "wrt_stflx", "surface tracer flux output", None),
    ("surf_flx_output_settings", "wrt_rstflx", "surface restoring flux output", None),
    ("basic_output_settings", "monthly_restarts", "monthly restarts", None),
    ("bgc_settings", "wrt_bgc_dia_avg", "BGC diagnostic averages output", None),
    ("tidal_frc_settings", "ana_tides", "analytical tides", None),
    ("tides_settings", "ana_tides", "analytical tides", None),
]  # fmt: skip

# (group, key, the model's warning sentence) for each `warn_on` call, in order.
WARN = [
    ("diagnostics_settings", "diag_uv",
     "momentum budget diagnostics (DIAGNOSTICS cpp key on the CPU) are not on the GPU"),
    ("diagnostics_settings", "diag_trc",
     "tracer budget diagnostics (DIAGNOSTICS cpp key on the CPU) are not on the GPU"),
    ("sponge_tune_settings", "ub_tune",
     "sponge tuning (SPONGE_TUNE cpp key on the CPU) is not on the GPU"),
    ("sponge_tune_settings", "wrt_sponge",
     "sponge tuning output (SPONGE_TUNE cpp key on the CPU) is not on the GPU"),
    ("calc_pflx_settings", "calc_pflx",
     "pressure-flux fields for nesting are not computed; restarts will not hold them"),
]  # fmt: skip


def _on(*switches):
    """A settings mapping with each ``(group, key)`` switched on."""
    settings: dict[str, dict[str, bool]] = {}
    for group, key in switches:
        settings.setdefault(group, {})[key] = True
    return settings


def _with_gate(group, key, gate):
    """The switches to turn on for ``group.key`` to count: it, and its gate."""
    return [(group, key), *([gate] if gate else [])]


def _no_warnings(settings, schema=V0_1_3):
    """Run the check, failing the test on any warning."""
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        check_gpu_features(settings, schema)


@pytest.fixture
def v0_11_0_namelist() -> RomsNamelistV0_11_0:
    """The 0.11.0 fixture with the one warn switch it has on (``calc_pflx``) off."""
    nml = RomsNamelistV0_11_0.read(V0_11_0_NAMELIST)
    nml.calc_pflx_settings.calc_pflx = False
    return nml


def test_tables_restate_upstream():
    assert [
        (s.group, s.key, s.what, s.when[0] if s.when else None)
        for s in _GPU_STOP_SWITCHES_V0_1_3
    ] == STOP
    assert [(s.group, s.key, s.what, s.when) for s in _GPU_WARN_SWITCHES_V0_1_3] == [
        (g, k, what, ()) for g, k, what in WARN
    ]


@pytest.mark.parametrize(("group", "key", "what", "gate"), STOP)
def test_each_stop_switch_alone_raises(group, key, what, gate):
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(_on(*_with_gate(group, key, gate)), V0_1_3)
    assert f"&{group} {key} = .true.: {what} is not available on the GPU model." in str(
        raised.value
    )
    assert raised.value.rule == "gpu_features"
    assert raised.value.section == group
    assert raised.value.keys == (key,)


@pytest.mark.parametrize(
    ("group", "key", "what", "gate"), [row for row in STOP if row[3]]
)
def test_a_gated_switch_counts_only_when_its_gate_is_on(group, key, what, gate):
    _no_warnings(_on((group, key)))  # gate absent
    _no_warnings({gate[0]: {gate[1]: False, key: True}})


def test_analytical_rivers_pass_while_river_source_is_off():
    _no_warnings(
        {"river_frc_settings": {"river_source": False, "river_analytical": True}}
    )


def test_a_gate_alone_is_not_a_violation():
    _no_warnings(
        _on(
            ("river_frc_settings", "river_source"),
            ("cdr_output_settings", "do_cdr_output"),
            ("cdr_gas_exch_output_settings", "do_cdr_gas_exch_output"),
            ("cdr_lite_output_settings", "do_cdr_lite_output"),
        )
    )


def test_every_stop_switch_on_at_once_is_listed_in_one_error():
    everything = [
        pair for group, key, _, gate in STOP for pair in _with_gate(group, key, gate)
    ]
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(_on(*everything), V0_1_3)
    message = str(raised.value)
    lines = [ln for ln in message.splitlines() if ln.startswith("  &")]
    assert lines == [
        f"  &{g} {k} = .true.: {what} is not available on the GPU model."
        for g, k, what, _ in STOP
    ]
    assert "(feature_guard)" in message
    assert message.endswith("Set them to .false. to run on the GPU.")
    # the first offender, in the model's order
    assert (raised.value.section, raised.value.keys) == (
        "river_frc_settings",
        ("river_analytical",),
    )


def test_two_offenders_are_both_reported_in_upstream_order():
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(
            _on(("zslice_settings", "do_zslice"), ("pipe_frc_settings", "pipe_source")),
            V0_1_3,
        )
    message = str(raised.value)
    assert message.index("&pipe_frc_settings") < message.index("&zslice_settings")
    assert raised.value.section == "pipe_frc_settings"


def test_a_switch_is_on_only_when_it_is_true():
    _no_warnings(
        {
            "pipe_frc_settings": {"pipe_source": False},
            "zslice_settings": {"do_zslice": None},
            "particles_settings": {"floats": 1},  # not the boolean True
        }
    )


@pytest.mark.parametrize(
    "settings", [{}, {"unrelated": {"x": True}}, {"zslice_settings": {}}]
)
def test_absent_groups_and_keys_are_off(settings):
    _no_warnings(settings)


@pytest.mark.parametrize(("group", "key", "sentence"), WARN)
def test_each_warn_switch_warns_without_raising(group, key, sentence):
    with pytest.warns(UserWarning) as record:
        check_gpu_features(_on((group, key)), V0_1_3)
    assert len(record) == 1
    assert f"&{group} {key} = .true.: {sentence}" in str(record[0].message)
    assert record[0].filename == __file__


def test_all_warn_switches_make_one_warning():
    with pytest.warns(UserWarning) as record:
        check_gpu_features(_on(*[(g, k) for g, k, _ in WARN]), V0_1_3)
    assert len(record) == 1
    for group, key, sentence in WARN:
        assert f"&{group} {key} = .true.: {sentence}" in str(record[0].message)


def test_warnings_are_emitted_before_the_error_when_both_apply():
    with (
        pytest.warns(UserWarning, match="calc_pflx"),
        pytest.raises(NamelistConsistencyError, match="do_zslice"),
    ):
        check_gpu_features(
            _on(("zslice_settings", "do_zslice"), ("calc_pflx_settings", "calc_pflx")),
            V0_1_3,
        )


def test_live_namelist_passes(v0_11_0_namelist):
    _no_warnings(v0_11_0_namelist)


def test_live_namelist_with_calc_pflx_on_warns():
    nml = RomsNamelistV0_11_0.read(V0_11_0_NAMELIST)  # the fixture has it on
    with pytest.warns(UserWarning, match="calc_pflx"):
        check_gpu_features(nml, V0_1_3)


def test_live_namelist_with_stop_switches_on_raises(v0_11_0_namelist):
    v0_11_0_namelist.pipe_frc_settings.pipe_source = True
    v0_11_0_namelist.river_frc_settings.river_source = True
    v0_11_0_namelist.river_frc_settings.river_analytical = True
    v0_11_0_namelist.cdr_lite_output_settings.do_cdr_lite_output = True
    v0_11_0_namelist.cdr_lite_output_settings.cdr_lite_monthly_averages = True
    v0_11_0_namelist.basic_output_settings.monthly_restarts = True
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(v0_11_0_namelist, V0_1_3)
    listed = [ln.split(" = ")[0] for ln in str(raised.value).splitlines() if "&" in ln]
    assert listed == [
        "  &river_frc_settings river_analytical",
        "  &pipe_frc_settings pipe_source",
        "  &cdr_lite_output_settings cdr_lite_monthly_averages",
        "  &basic_output_settings monthly_restarts",
    ]


def test_live_namelist_of_a_schema_without_the_group_is_fine():
    """The 0.5.0 schema has no ``cdr_lite_output_settings`` or ``pio_settings``."""
    nml = RomsNamelistV0_5_0.read(V0_5_0_NAMELIST)
    nml.calc_pflx_settings.calc_pflx = False
    _no_warnings(nml)


# ---- 0.2.0: cpu_only_groups.F90 and the namelist readers ----

# (group, key, what, gates) for each switch that stops the model, in the module's
# order: `read_cpu_only_groups`'s `nml_off` calls (src/host/cpu_only_groups.F90:59-93),
# then the readers of the features the GPU has in some settings. A gate is an
# alternative: one of them being true is enough.
STOP_V0_2_0 = [
    ("diagnostics_settings", "diag_uv", "momentum budget diagnostics", ()),
    ("diagnostics_settings", "diag_trc", "tracer budget diagnostics", ()),
    ("particles_settings", "floats", "particles (floats)", ()),
    ("zslice_settings", "do_zslice", "z-slice output", ()),
    ("pipe_frc_settings", "pipe_source", "pipe (point source) forcing", ()),
    ("nhmg_settings", "nhmg", "the non-hydrostatic solver (NHMG)", ()),
    ("frc_output_settings", "wrt_frc", "forcing output", ()),
    ("surf_flx_output_settings", "wrt_smflx", "surface momentum flux output", ()),
    ("surf_flx_output_settings", "wrt_stflx", "surface tracer flux output", ()),
    ("surf_flx_output_settings", "wrt_rstflx", "surface restoring flux output", ()),
    ("surf_flx_output_settings", "wrt_swflx", "surface water flux (P-E) output", ()),
    ("river_frc_settings", "river_analytical", "analytical river forcing",
     (("river_frc_settings", "river_source"),)),
    ("tidal_frc_settings", "ana_tides", "analytical tides",
     (("tidal_frc_settings", "pot_tides"), ("tidal_frc_settings", "bry_tides"))),
    ("basic_output_settings", "monthly_restarts", "monthly restarts", ()),
    ("cdr_output_settings", "cdr_monthly_averages", "monthly CDR averages",
     (("cdr_output_settings", "do_cdr_output"),)),
    ("cdr_gas_exch_output_settings", "cdr_gas_monthly_averages",
     "monthly CDR gas-exchange averages",
     (("cdr_gas_exch_output_settings", "do_cdr_gas_exch_output"),)),
    ("cdr_lite_output_settings", "cdr_lite_monthly_averages",
     "monthly CDR_LITE averages",
     (("cdr_lite_output_settings", "do_cdr_lite_output"),)),
]  # fmt: skip

_SIDES = ("obc_west", "obc_east", "obc_south", "obc_north")
_BOUNDARY_ALL_OPEN = {
    **dict.fromkeys(_SIDES, True),
    "ew_periodic": False,
    "ns_periodic": False,
}
_BOUNDARY_CLOSED = {**_BOUNDARY_ALL_OPEN, **dict.fromkeys(_SIDES, False)}
_BOUNDARY_PERIODIC = {**_BOUNDARY_ALL_OPEN, "ew_periodic": True, "ns_periodic": True}
_LMD_FLAGS = ("lmd_kpp", "lmd_bkpp", "lmd_nonlocal", "lmd_rimix")
_RESTORING = ("restore_sss", "restore_sst", "restore_dic_alk")
_EXTRACT_ARRAYS = {
    "extract_file": ["a.nc", "b.nc"],
    "extract_root_name": ["a", "b"],
    "n_chd": [10, 10],
    "theta_s_chd": [5.0, 5.0],
    "theta_b_chd": [2.0, 2.0],
    "hc_chd": [250.0, 250.0],
}


def _dia(names, *, his=True, avg=False, use_marbl=True):
    """Settings with a MARBL diagnostics list and the diagnostics streams."""
    return {
        "marbl_biogeochemistry_settings": {
            "use_marbl": use_marbl,
            "marbl_diagnostics_to_write": names,
        },
        "bgc_settings": {"wrt_bgc_dia_his": his, "wrt_bgc_dia_avg": avg},
    }


# (id, settings, first section, first keys, text in the error): every value stop
# alone. `RomsGpuNamelistV0_2_0` accepts each of them, which is why the rule has it.
VALUE_STOPS_V0_2_0 = [
    ("salinity", {"param_settings": {"salinity": False}},
     "param_settings", ("salinity",), "&param_settings salinity = .false.:"),
    ("ana_grid", {"grid_settings": {"ana_grid": True}},
     "grid_settings", ("ana_grid",), "&grid_settings ana_grid = .true.:"),
    ("spherical", {"grid_settings": {"spherical": False, "curvgrid": True}},
     "grid_settings", ("spherical", "curvgrid"), "&grid_settings spherical, curvgrid:"),
    ("curvgrid", {"grid_settings": {"spherical": True, "curvgrid": False}},
     "grid_settings", ("spherical", "curvgrid"), "&grid_settings spherical, curvgrid:"),
    ("ana_initial", {"initial_conditions": {"ana_initial": True}},
     "initial_conditions", ("ana_initial",),
     "&initial_conditions ana_initial = .true.:"),
    ("adv_isoneutral", {"numerics_settings": {"adv_isoneutral": True}},
     "numerics_settings", ("adv_isoneutral",),
     "&numerics_settings adv_isoneutral = .true.:"),
    ("parabolic_splines", {"numerics_settings": {"parabolic_splines": True}},
     "numerics_settings", ("parabolic_splines",),
     "&numerics_settings parabolic_splines = .true.:"),
    ("uv_adv", {"numerics_settings": {"uv_adv": False, "uv_cor": True}},
     "numerics_settings", ("uv_adv", "uv_cor"), "&numerics_settings uv_adv, uv_cor:"),
    ("uv_cor", {"numerics_settings": {"uv_adv": True, "uv_cor": False}},
     "numerics_settings", ("uv_adv", "uv_cor"), "&numerics_settings uv_adv, uv_cor:"),
    ("eos", {"eos_settings": {"eos": "linear"}},
     "eos_settings", ("eos",), "&eos_settings eos is not 'nonlinear'"),
    ("vmix_background", {"vertical_mixing_settings": {"vmix_scheme": "background"}},
     "vertical_mixing_settings", ("vmix_scheme",),
     "&vertical_mixing_settings vmix_scheme is not 'lmd'"),
    ("vmix_analytical", {"vertical_mixing_settings": {"vmix_scheme": "analytical"}},
     "vertical_mixing_settings", ("vmix_scheme",),
     "&vertical_mixing_settings vmix_scheme is not 'lmd'"),
    *[
        (
            flag,
            {"vertical_mixing_settings": {**dict.fromkeys(_LMD_FLAGS, True),
                                          flag: False}},
            "vertical_mixing_settings",
            _LMD_FLAGS,
            "&vertical_mixing_settings lmd_kpp, lmd_bkpp, lmd_nonlocal, lmd_rimix:",
        )
        for flag in _LMD_FLAGS
    ],
    ("lmd_convec", {"vertical_mixing_settings": {"lmd_convec": True}},
     "vertical_mixing_settings", ("lmd_convec",),
     "&vertical_mixing_settings lmd_convec = .true.:"),
    ("gamma2", {"horizontal_mixing_settings": {"gamma2": 0.5},
                "boundary_settings": _BOUNDARY_ALL_OPEN},
     "horizontal_mixing_settings", ("gamma2",),
     "&horizontal_mixing_settings only gamma2 = 1"),
    ("gamma2_periodic_in_one_direction",
     {"horizontal_mixing_settings": {"gamma2": 0.5},
      "boundary_settings": {**_BOUNDARY_ALL_OPEN, "ew_periodic": True}},
     "horizontal_mixing_settings", ("gamma2",),
     "&horizontal_mixing_settings only gamma2 = 1"),
    *[
        (
            key,
            {"boundary_settings": {**_BOUNDARY_ALL_OPEN, key: value}},
            "boundary_settings",
            (key,),
            f"&boundary_settings {key} is not at its default",
        )
        for key, value in (
            ("obc_m2", "specified"),
            ("obc_m3", "gradient"),
            ("obc_t", "gradient"),
            ("obc_rad", "normal"),
            ("use_m3_boundary_data", False),
            ("use_t_boundary_data", False),
        )
    ],
    ("obc_scheme_with_one_side_open",
     {"boundary_settings": {**_BOUNDARY_CLOSED, "obc_north": True,
                            "obc_m2": "gradient"}},
     "boundary_settings", ("obc_m2",), "&boundary_settings obc_m2 is not at its"),
    ("obc_scheme_with_a_side_open_in_the_other_direction",
     {"boundary_settings": {**_BOUNDARY_ALL_OPEN, "ew_periodic": True,
                            "obc_t": "gradient"}},
     "boundary_settings", ("obc_t",), "&boundary_settings obc_t is not at its"),
    *[
        (
            f"{switch}_with_{frc_type}_forcing",
            {"surface_restoring_settings": {switch: True},
             "surf_frc_settings": {"surf_frc_type": frc_type}},
            "surface_restoring_settings",
            (switch,),
            f"&surface_restoring_settings {switch} = .true. needs surf_frc_settings",
        )
        for switch in _RESTORING
        for frc_type in ("flux", "none")
    ],
    ("restore_dic_alk_without_marbl",
     {"surface_restoring_settings": {"restore_dic_alk": True},
      "marbl_biogeochemistry_settings": {"use_marbl": False}},
     "surface_restoring_settings", ("restore_dic_alk",),
     "&surface_restoring_settings restore_dic_alk = .true. needs MARBL"),
    ("rivers_ew_periodic",
     {"river_frc_settings": {"river_source": True},
      "boundary_settings": {**_BOUNDARY_ALL_OPEN, "ew_periodic": True}},
     "river_frc_settings", ("river_source",),
     "&river_frc_settings river_source = .true. on a periodic grid"),
    ("rivers_ns_periodic",
     {"river_frc_settings": {"river_source": True},
      "boundary_settings": {**_BOUNDARY_ALL_OPEN, "ns_periodic": True}},
     "river_frc_settings", ("river_source",),
     "&river_frc_settings river_source = .true. on a periodic grid"),
    ("nt_bgc_without_marbl",
     {"param_settings": {"nt_bgc": 32},
      "marbl_biogeochemistry_settings": {"use_marbl": False}},
     "param_settings", ("nt_bgc",), "&param_settings nt_bgc > 0 but"),
    ("marbl_without_tracers",
     {"param_settings": {"nt_bgc": 0},
      "marbl_biogeochemistry_settings": {"use_marbl": True}},
     "param_settings", ("nt_bgc",), "&param_settings nt_bgc does not match"),
    ("boundary_export_without_tracers",
     {"upscale_settings": {"do_upscale": True},
      "marbl_biogeochemistry_settings": {"use_marbl": False},
      "param_settings": {"nt_cdr_oae": 0, "nt_cdr_dor": 0}},
     "upscale_settings", ("do_upscale",),
     "&upscale_settings do_upscale = .true. needs MARBL tracers"),
    ("marbl_diagnostic_outside_the_set", _dia(["PH", "photoC_TOT"]),
     "marbl_biogeochemistry_settings", ("marbl_diagnostics_to_write",),
     "&marbl_biogeochemistry_settings marbl_diagnostics_to_write names"),
    ("marbl_diagnostic_of_the_average_stream",
     _dia(["photoC_TOT"], his=False, avg=True),
     "marbl_biogeochemistry_settings", ("marbl_diagnostics_to_write",),
     "&marbl_biogeochemistry_settings marbl_diagnostics_to_write names"),
    ("marbl_diagnostic_in_the_wrong_case", _dia("ph"),
     "marbl_biogeochemistry_settings", ("marbl_diagnostics_to_write",),
     "&marbl_biogeochemistry_settings marbl_diagnostics_to_write names"),
    ("second_extract_child", {"extract_data_settings": _EXTRACT_ARRAYS},
     "extract_data_settings", tuple(_EXTRACT_ARRAYS),
     "&extract_data_settings extract_file, extract_root_name"),
]  # fmt: skip
_IDS = [row[0] for row in VALUE_STOPS_V0_2_0]
_ROWS = [row[1:] for row in VALUE_STOPS_V0_2_0]


@pytest.fixture
def v0_2_0_namelist() -> RomsGpuNamelistV0_2_0:
    """The 0.17.0 fixture, the namelist the 0.2.0 GPU release shares."""
    return RomsGpuNamelistV0_2_0.read(V0_17_0_NAMELIST)


def _stops(settings):
    """The error ``check_gpu_features`` raises for ``settings`` on 0.2.0."""
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(settings, V0_2_0)
    return raised.value


def test_v0_2_0_switch_table_restates_upstream():
    assert [
        (s.group, s.key, s.what, s.when) for s in _GPU_STOP_SWITCHES_V0_2_0
    ] == STOP_V0_2_0


@pytest.mark.parametrize(("group", "key", "what", "gates"), STOP_V0_2_0)
def test_each_v0_2_0_stop_switch_alone_raises(group, key, what, gates):
    error = _stops(_on((group, key), *gates[:1]))
    assert f"&{group} {key} = .true.: {what} is not available on the GPU model." in str(
        error
    )
    assert "(cpu_only_groups and the namelist readers)" in str(error)
    assert "feature_guard" not in str(error)
    assert (error.rule, error.section, error.keys) == ("gpu_features", group, (key,))


@pytest.mark.parametrize(
    ("group", "key", "what", "gates"), [row for row in STOP_V0_2_0 if row[3]]
)
def test_a_gated_v0_2_0_switch_counts_only_when_a_gate_is_on(group, key, what, gates):
    _no_warnings(_on((group, key)), V0_2_0)  # no gate
    _no_warnings(
        {**{g: {k: False} for g, k in gates}, group: {key: True}}, V0_2_0
    )  # every gate off
    for gate in gates:  # any one gate does
        assert _stops(_on((group, key), gate)).keys == (key,)


@pytest.mark.parametrize(("settings", "section", "keys", "text"), _ROWS, ids=_IDS)
def test_each_v0_2_0_value_stop_raises(settings, section, keys, text):
    error = _stops(settings)
    assert text in str(error)
    assert (error.rule, error.section, error.keys) == ("gpu_features", section, keys)


@pytest.mark.parametrize(("settings", "section", "keys", "text"), _ROWS, ids=_IDS)
def test_a_v0_2_0_value_stop_is_one_the_schema_accepts(
    v0_2_0_namelist, settings, section, keys, text
):
    """The rule does not copy a refusal the schema makes: the value validates."""
    dump = v0_2_0_namelist.model_dump()
    for group, values in settings.items():
        dump[group] = {**dump[group], **values}
    nml = RomsGpuNamelistV0_2_0.model_validate(dump)
    assert text in str(_stops(nml))


def test_every_v0_2_0_value_stop_is_tested():
    tested = {(row[2], row[3]) for row in VALUE_STOPS_V0_2_0}
    assert {(r.group, r.keys) for r in _GPU_VALUE_STOPS_V0_2_0} <= tested


def test_the_gpu_diagnostic_set_is_the_one_the_model_computes():
    assert len(_GPU_MARBL_DIAGNOSTICS) == 13  # NDIA2 = 9, NDIA3 = 4
    assert {"PH", "pCO2SURF", "zsatcalc", "CO3", "co3_sat_arag"} <= set(
        _GPU_MARBL_DIAGNOSTICS
    )


def test_the_fixture_namelist_passes_on_v0_2_0_without_a_warning(v0_2_0_namelist):
    _no_warnings(v0_2_0_namelist, V0_2_0)


def test_diag_uv_warns_on_v0_1_3_and_stops_on_v0_2_0():
    settings = _on(("diagnostics_settings", "diag_uv"))
    with pytest.warns(UserWarning, match="momentum budget diagnostics"):
        check_gpu_features(settings, V0_1_3)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        error = _stops(settings)
    assert "&diagnostics_settings diag_uv = .true.: momentum budget diagnostics" in str(
        error
    )


@pytest.mark.parametrize(
    "boundary",
    [
        {**_BOUNDARY_CLOSED, "obc_m2": "specified", "obc_t": "gradient"},
        {**_BOUNDARY_PERIODIC, "obc_m3": "gradient", "use_t_boundary_data": False},
        {**_BOUNDARY_CLOSED, "ew_periodic": True, "obc_m2": "gradient"},
        {**_BOUNDARY_ALL_OPEN, "ns_periodic": True, "ew_periodic": True,
         "obc_rad": "normal"},
        {**_BOUNDARY_ALL_OPEN, "ew_periodic": True, "obc_south": False,
         "obc_north": False, "obc_m2": "gradient"},
    ],
    ids=["all sides closed", "doubly periodic", "closed", "periodic", "open sides periodic"],
)  # fmt: skip
def test_obc_schemes_pass_when_no_side_stays_open(boundary):
    _no_warnings({"boundary_settings": boundary}, V0_2_0)


def test_the_default_obc_schemes_pass_with_open_sides():
    _no_warnings({"boundary_settings": _BOUNDARY_ALL_OPEN}, V0_2_0)


@pytest.mark.parametrize("gamma2", [0.5, 2.0])
def test_gamma2_passes_when_the_grid_is_doubly_periodic(gamma2):
    _no_warnings(
        {
            "horizontal_mixing_settings": {"gamma2": gamma2},
            "boundary_settings": _BOUNDARY_PERIODIC,
        },
        V0_2_0,
    )


def test_gamma2_of_one_passes_on_a_closed_grid():
    _no_warnings(
        {
            "horizontal_mixing_settings": {"gamma2": 1.0},
            "boundary_settings": _BOUNDARY_ALL_OPEN,
        },
        V0_2_0,
    )


@pytest.mark.parametrize(
    "settings",
    [
        {"numerics_settings": {"uv_adv": False}},
        {"grid_settings": {"spherical": False}},
        {"vertical_mixing_settings": {"lmd_kpp": False}},
        {"horizontal_mixing_settings": {"gamma2": 0.5}},
        {"horizontal_mixing_settings": {"gamma2": 0.5},
         "boundary_settings": {"ew_periodic": False}},
        {"boundary_settings": {"obc_m2": "gradient"}},
        {"param_settings": {"nt_bgc": 32}},
        {"param_settings": {"nt_bgc": 0}},
        {"surface_restoring_settings": {"restore_sss": True}},
        {"river_frc_settings": {"river_source": True}},
        {"marbl_biogeochemistry_settings": {"marbl_diagnostics_to_write": "foo"}},
        {"extract_data_settings": {"extract_file": ["a.nc", "b.nc"]}},
    ],
)  # fmt: skip
def test_a_partial_mapping_without_every_value_of_a_row_does_not_fire(settings):
    """The composed namelist, which has every value, is checked again before launch."""
    _no_warnings(settings, V0_2_0)


@pytest.mark.parametrize(
    "names",
    [[], "", ["PH", "CO3"], list(_GPU_MARBL_DIAGNOSTICS), ["PH", ""], "PH"],
)
def test_marbl_diagnostics_in_the_gpu_set_pass(names):
    _no_warnings(_dia(names), V0_2_0)


@pytest.mark.parametrize(
    "settings",
    [
        _dia(["photoC_TOT"], his=False, avg=False),
        _dia(["photoC_TOT"], use_marbl=False),
    ],
    ids=["streams off", "no MARBL"],
)
def test_marbl_diagnostics_outside_the_set_pass_without_a_diagnostics_stream(settings):
    _no_warnings(settings, V0_2_0)


def test_restoring_passes_with_bulk_forcing_and_marbl():
    _no_warnings(
        {
            "surface_restoring_settings": dict.fromkeys(_RESTORING, True),
            "surf_frc_settings": {"surf_frc_type": "bulk"},
            "marbl_biogeochemistry_settings": {"use_marbl": True},
        },
        V0_2_0,
    )


def test_extract_arrays_of_one_child_pass():
    _no_warnings(
        {
            "extract_data_settings": {
                **dict.fromkeys(_EXTRACT_ARRAYS, 1),
                "extract_file": ["a.nc"],
                "n_chd": [10],
                "extract_root_name": "a",
            },
        },
        V0_2_0,
    )


def test_one_error_lists_every_hit_switches_first_and_names_the_first():
    error = _stops(
        {
            "numerics_settings": {"uv_adv": False, "uv_cor": True},
            "eos_settings": {"eos": "linear"},
            "diagnostics_settings": {"diag_trc": True},
            "nhmg_settings": {"nhmg": True},
        }
    )
    lines = [ln for ln in str(error).splitlines() if ln.startswith("  &")]
    assert [ln.split(" ")[3] for ln in lines] == [
        "diag_trc",
        "nhmg",
        "uv_adv,",
        "eos",
    ]
    assert (error.section, error.keys) == ("diagnostics_settings", ("diag_trc",))
    assert str(error).endswith(
        "Set the switches to .false., and the other settings to values the GPU "
        "model supports, to run on the GPU."
    )


def test_a_value_stop_names_the_first_when_no_switch_is_on():
    error = _stops(
        {
            "eos_settings": {"eos": "linear"},
            "numerics_settings": {"adv_isoneutral": True},
        }
    )
    assert (error.section, error.keys) == ("numerics_settings", ("adv_isoneutral",))


def test_a_live_v0_2_0_namelist_with_hits_raises_and_lists_them(v0_2_0_namelist):
    v0_2_0_namelist.eos_settings.eos = "linear"
    v0_2_0_namelist.eos_settings.tcoef = 0.2
    v0_2_0_namelist.eos_settings.t0 = 10.0
    v0_2_0_namelist.eos_settings.scoef = 0.8
    v0_2_0_namelist.eos_settings.s0 = 35.0
    v0_2_0_namelist.particles_settings.floats = True
    error = _stops(v0_2_0_namelist)
    assert "&particles_settings floats = .true." in str(error)
    assert "&eos_settings eos is not 'nonlinear'" in str(error)


def test_the_guard_follows_the_schema_not_the_values():
    """A 0.1.3 schema knows nothing of the 0.2.0 value stops, nor 0.2.0 of 0.1.3's."""
    _no_warnings({"eos_settings": {"eos": "linear"}}, V0_1_3)
    _no_warnings(_on(("cdr_tracer_output_settings", "do_cdr_tracer_output")), V0_2_0)


# ---- 0.3.1: 0.2.0's guard and the spline stops of the 0.18.0 namelist ----

SPLINE_BLOCKS = ["active_vertical", "passive_vertical"]


def _stops_v0_3_1(settings):
    """The error ``check_gpu_features`` raises for ``settings`` on 0.3.1."""
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_features(settings, V0_3_1)
    return raised.value


def test_the_guard_is_selected_by_the_release_the_schema_reads():
    assert _gpu_guard(V0_1_3).source == "feature_guard"
    # roms-marbl-gpu 0.3.0 reads the 0.17.0 namelist (RomsGpuNamelistV0_2_0)
    assert _gpu_guard(V0_2_0).value_stops == _GPU_VALUE_STOPS_V0_2_0
    assert _gpu_guard(V0_3_1).value_stops == _GPU_VALUE_STOPS_V0_3_1
    assert _gpu_guard(V0_3_1).stop_switches == _gpu_guard(V0_2_0).stop_switches
    assert _GPU_VALUE_STOPS_V0_3_1[: len(_GPU_VALUE_STOPS_V0_2_0)] == (
        _GPU_VALUE_STOPS_V0_2_0
    )
    assert len(_GPU_VALUE_STOPS_V0_3_1) == len(_GPU_VALUE_STOPS_V0_2_0) + 2


@pytest.mark.parametrize("key", SPLINE_BLOCKS)
def test_a_spline_vertical_scheme_stops_on_0_3_1(key):
    error = _stops_v0_3_1({"tracer_advection_settings": {key: "spline"}})
    assert (
        f"&tracer_advection_settings {key} = 'spline': parabolic splines are UCLA"
        in (str(error))
    )
    assert (error.rule, error.section, error.keys) == (
        "gpu_features",
        "tracer_advection_settings",
        (key,),
    )


def test_both_blocks_on_spline_are_listed_in_one_error():
    error = _stops_v0_3_1(
        {"tracer_advection_settings": dict.fromkeys(SPLINE_BLOCKS, "spline")}
    )
    assert all(f"{key} = 'spline'" in str(error) for key in SPLINE_BLOCKS)


@pytest.mark.parametrize("key", SPLINE_BLOCKS)
@pytest.mark.parametrize("scheme", ["default", "u3", "c4"])
def test_the_other_vertical_schemes_pass_on_0_3_1(key, scheme):
    _no_warnings({"tracer_advection_settings": {key: scheme}}, V0_3_1)


@pytest.mark.parametrize("key", SPLINE_BLOCKS)
def test_a_spline_vertical_scheme_is_not_a_stop_of_0_2_0(key):
    """0.2.0 and 0.3.0 do not read the group (their schema has none), so no such stop."""
    _no_warnings({"tracer_advection_settings": {key: "spline"}}, V0_2_0)


def test_live_0_18_0_namelists_pass_on_0_3_1_but_for_a_spline_scheme():
    """The GPU reads ``lmd_vsmooth`` from 0.3.1, either value."""
    gpu = V0_3_1.read(FIXTURES / "gpu_namelist_template_0_3_1.nml")
    _no_warnings(gpu, V0_3_1)
    cpu = RomsNamelistV0_18_0.read(FIXTURES / "example_namelist_v0_18_0.nml")
    cpu.vertical_mixing_settings.lmd_vsmooth = False
    _no_warnings(cpu, V0_3_1)
    cpu.tracer_advection_settings.passive_vertical = "spline"
    assert "passive_vertical = 'spline'" in str(_stops_v0_3_1(cpu))


def _mpdata_settings(
    scheme="mpdata", passive=0, bgc=0, oae=0, dor=0
) -> dict[str, dict[str, object]]:
    return {
        "tracer_advection_settings": {"passive_horizontal": scheme},
        "param_settings": {
            "nt_passive": passive,
            "nt_bgc": bgc,
            "nt_cdr_oae": oae,
            "nt_cdr_dor": dor,
        },
        "marbl_biogeochemistry_settings": {"use_marbl": bgc > 0},
    }


@pytest.mark.parametrize(
    "counts",
    [
        {"passive": 128},
        {"passive": 96, "bgc": 32},
        {"passive": 100, "bgc": 20, "oae": 2, "dor": 4},  # 100 + 20 + 4 + 4 = 128
    ],
)
def test_mpdata_runs_on_128_passive_tracers(counts):
    _no_warnings(_mpdata_settings(**counts), V0_3_1)


@pytest.mark.parametrize(
    "counts",
    [
        {"passive": 129},
        {"passive": 97, "bgc": 32},
        {"bgc": 32, "oae": 48, "dor": 1},  # 32 + 96 + 1 = 129
        {"passive": 100, "bgc": 20, "oae": 2, "dor": 5},  # 129
    ],
)
def test_mpdata_stops_on_more_than_128_passive_tracers(counts):
    """The guard gives the one message there is for the limit, count included."""
    error = _stops_v0_3_1(_mpdata_settings(**counts))
    assert "This run has 129: " in str(error)
    assert error.rule == "gpu_tracer_count"


@pytest.mark.parametrize("scheme", ["u3", "hsimt"])
def test_the_start_up_guard_leaves_the_other_schemes_to_the_tracer_count(scheme):
    """The model stops them at the first step, not at start-up (Rule M)."""
    settings = _mpdata_settings(scheme, passive=129)
    _no_warnings(settings, V0_3_1)
    with pytest.raises(NamelistConsistencyError, match="at most 128 passive"):
        check_gpu_tracer_count(settings)


@pytest.mark.parametrize(
    ("passive", "stops"), [(128, False), (129, True), ([1, 2], False)]
)
def test_a_partial_mapping_gives_the_fewest_tracers(passive, stops):
    """A blueprint's bare overrides stop MPDATA on the counts they hold; the schema
    refuses what is no count.
    """
    settings = {
        "tracer_advection_settings": {"passive_horizontal": "mpdata"},
        "param_settings": {"nt_passive": passive},
    }
    if stops:
        assert _stops_v0_3_1(settings).rule == "gpu_tracer_count"
    else:
        _no_warnings(settings, V0_3_1)


def test_mpdata_is_no_setting_of_0_2_0():
    _no_warnings(_mpdata_settings(passive=300), V0_2_0)


def _counts(*, use_marbl=False, **param) -> dict[str, dict[str, object]]:
    return {
        "param_settings": param,
        "marbl_biogeochemistry_settings": {"use_marbl": use_marbl},
    }


@pytest.mark.parametrize(
    "settings",
    [
        _counts(nt_cdr_oae=64),
        _counts(nt_cdr_dor=128),
        _counts(nt_passive=128),
        _counts(use_marbl=True, nt_bgc=32, nt_cdr_oae=48),
        _counts(use_marbl=True, nt_bgc=32, nt_cdr_dor=96),
        _counts(use_marbl=True, nt_bgc=32, nt_passive=3, nt_cdr_oae=40, nt_cdr_dor=13),
        # MARBL's tracers are the run's only with MARBL on
        _counts(nt_bgc=32, nt_cdr_oae=64),
        # ROMS reads a negative number of passive tracers as none
        _counts(nt_passive=-1, nt_cdr_dor=128),
    ],
)
def test_a_run_of_128_passive_tracers_passes(settings):
    """128 is the limit; one more of any kind (a pair of OAE tracers is two) is over."""
    assert sum(count for _, count in gpu_passive_tracers(settings)) == 128
    check_gpu_tracer_count(settings)

    settings["param_settings"]["nt_cdr_dor"] = (
        settings["param_settings"].get("nt_cdr_dor", 0) + 1
    )
    with pytest.raises(NamelistConsistencyError, match="This run has 129: "):
        check_gpu_tracer_count(settings)


def test_a_namelist_that_sets_no_tracers_passes():
    check_gpu_tracer_count({})


def test_the_tracer_error_names_the_limit_the_count_and_its_parts():
    settings = _counts(use_marbl=True, nt_bgc=32, nt_cdr_oae=50)

    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_tracer_count(settings)

    assert "at most 128 passive tracers" in str(raised.value)
    assert (
        "This run has 132: 32 MARBL tracers (nt_bgc) + "
        "100 CDR_LITE OAE tracers (2 x nt_cdr_oae)." in str(raised.value)
    )
    assert raised.value.rule == "gpu_tracer_count"
    assert raised.value.section == "param_settings"


@pytest.mark.parametrize(
    ("counts", "remedy"),
    [
        ({"nt_passive": 129}, "Run fewer tracers."),
        ({"nt_cdr_oae": 65}, "split the releases over several runs."),
        (
            {"nt_cdr_dor": 97, "nt_bgc": 32, "use_marbl": True},
            "split the releases over several runs, or run them without MARBL.",
        ),
        # 130 without MARBL
        (
            {"nt_cdr_oae": 65, "nt_bgc": 32, "use_marbl": True},
            "split the releases over several runs.",
        ),
    ],
)
def test_the_tracer_error_advises_only_what_the_run_can_change(counts, remedy):
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_tracer_count(_counts(**counts))

    assert str(raised.value).endswith(remedy)


def test_a_whole_namelist_is_counted_as_its_dump_is(v0_2_0_namelist):
    v0_2_0_namelist.param_settings.nt_cdr_oae = 64
    v0_2_0_namelist.param_settings.nt_passive = 0
    v0_2_0_namelist.marbl_biogeochemistry_settings.use_marbl = False
    check_gpu_tracer_count(v0_2_0_namelist)
    v0_2_0_namelist.param_settings.nt_passive = 1
    for settings in (v0_2_0_namelist, v0_2_0_namelist.model_dump()):
        with pytest.raises(NamelistConsistencyError, match="This run has 129: "):
            check_gpu_tracer_count(settings)


@pytest.mark.parametrize(
    "tracers", [{"use_marbl": True, "nt_bgc": 32}, {"nt_cdr_oae": 1}, {"nt_cdr_dor": 1}]
)
def test_the_boundary_export_runs_with_marbl_or_cdr_lite_tracers(tracers):
    counts = {"nt_bgc": 0, "nt_cdr_oae": 0, "nt_cdr_dor": 0, **tracers}
    settings = _counts(**counts) | {"upscale_settings": {"do_upscale": True}}
    _no_warnings(settings, V0_2_0)


def test_the_boundary_export_is_no_record_of_the_server():
    """64 OAE pairs on four sides are 516 variables in a `_uscl` file, which one rank
    writes without the server and its limit of 256.
    """
    settings = _counts(nt_cdr_oae=64) | {
        "upscale_settings": {"do_upscale": True},
        "basic_output_settings": {"wrt_file_rst": True},
    }
    assert [r.stream for r in gpu_records(settings, writers=1)] == ["_rst"]
    check_gpu_record_sizes(settings, writers=1)


def test_the_0_3_1_guard_keeps_every_0_2_0_value_stop():
    error = _stops_v0_3_1({"eos_settings": {"eos": "linear"}})
    assert "&eos_settings eos is not 'nonlinear'" in str(error)


# Rule G: (group, key, size, remedy) of the arrays the GPU model declares smaller
# than ucla-roms, restated from upstream (`frcfiles(max_frc)`, `max_frc = 64`,
# src/host/frc_io.F90:29 at v0.1.3-beta, :31 at 0.2.0).
ARRAY_SIZES = [
    (
        "forcing_files",
        "frcfiles",
        64,
        "Use fewer, larger forcing files (for nest-from boundary files, a larger "
        "nrpf_extract in the parent run).",
    )
]


def _frcfiles(n: int) -> dict[str, dict[str, list[str]]]:
    return {"forcing_files": {"frcfiles": [f"roms_frc.{i}.nc" for i in range(n)]}}


def test_array_size_table_matches_upstream():
    assert list(_GPU_ARRAY_SIZES) == ARRAY_SIZES


@pytest.mark.parametrize("n", [1, 64])
def test_forcing_files_within_the_gpu_limit_pass(n):
    check_gpu_array_sizes(_frcfiles(n))


@pytest.mark.parametrize(
    "settings",
    [
        {"forcing_files": {"frcfiles": "roms_frc.nc"}},
        {"forcing_files": {}},
        {},
    ],
)
def test_a_scalar_or_missing_frcfiles_passes(settings):
    check_gpu_array_sizes(settings)


def test_more_forcing_files_than_the_gpu_reads_raise():
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_array_sizes(_frcfiles(65))
    assert raised.value.rule == "gpu_array_sizes"
    assert raised.value.section == "forcing_files"
    assert raised.value.keys == ("frcfiles",)
    message = str(raised.value)
    assert (
        "&forcing_files frcfiles: 65 values; the GPU model reads at most 64" in message
    )
    assert "Use fewer, larger forcing files" in message


@pytest.mark.parametrize("n", [3, 28, 512])
def test_one_akt_bak_and_tnu2_per_tracer_passes(n):
    """v0.1.3-beta reads ``akt_bak`` and ``tnu2`` one value per tracer, as ucla-roms."""
    check_gpu_array_sizes(
        {
            "vertical_mixing_settings": {"akt_bak": [0.0] * n},
            "tracer_diff2": {"tnu2": [0.0] * n},
        }
    )


def test_a_live_cpu_namelist_passes(v0_11_0_namelist):
    """A CPU 0.11.0 namelist, one `akt_bak` per tracer, is one the GPU reads."""
    assert len(v0_11_0_namelist.vertical_mixing_settings.akt_bak) > 2
    check_gpu_array_sizes(v0_11_0_namelist)


def test_a_live_namelist_with_too_many_forcing_files_raises(v0_11_0_namelist):
    v0_11_0_namelist.forcing_files.frcfiles = [f"f{i}.nc" for i in range(65)]
    with pytest.raises(NamelistConsistencyError, match="frcfiles: 65 values"):
        check_gpu_array_sizes(v0_11_0_namelist)


# Rule L: the variables roms-marbl-gpu holds in one output record (MAXV = 256,
# src/host/io_server.F90:66).

CDRTRC = "cdr_lite_output_settings"


def _merge(*mappings: dict) -> dict:
    merged: dict = {}
    for mapping in mappings:
        for group, values in mapping.items():
            merged.setdefault(group, {}).update(values)
    return merged


def _variables(settings, stream: str, writers: int = 1) -> int:
    records = {r.stream: r for r in gpu_records(settings, writers=writers)}
    return records[stream].variables


def _cdrtrc(oae: int = 3, dor: int = 5, **switches) -> dict:
    return {
        "param_settings": {"nt_cdr_oae": oae, "nt_cdr_dor": dor},
        CDRTRC: {"do_cdr_lite_output": True, **switches},
    }


def _rst(**param) -> dict:
    return {
        "basic_output_settings": {"wrt_file_rst": True},
        "param_settings": param,
    }


def _his(**param) -> dict:
    return {
        "basic_output_settings": {"wrt_file_his": True},
        "param_settings": param,
    }


def _avg(names, *, use_marbl=True, ts=None, **param) -> dict:
    return {
        "basic_output_settings": {"wrt_file_avg": True},
        "ts_output_settings": ts or {},
        "param_settings": param,
        "marbl_biogeochemistry_settings": {
            "use_marbl": use_marbl,
            "marbl_tracers_to_write": names,
        },
    }


def _rnd(nt_passive: int) -> dict:
    return {
        "random_output_settings": {"do_random": True},
        "param_settings": {"nt_passive": nt_passive},
    }


def test_the_record_limit_is_the_server_size():
    assert GPU_MAX_RECORD_VARIABLES == 256


@pytest.mark.parametrize(
    "stream, at_limit, over, keys, remedy",
    [
        (
            "_cdrtrc",
            _cdrtrc(0, 256, wrt_tracers=True),
            _cdrtrc(0, 257, wrt_tracers=True),
            ("wrt_tracers",),
            "switch off parts of &cdr_lite_output_settings",
        ),
        (
            "_rst",
            _rst(nt_passive=239),
            _rst(nt_passive=240),
            ("nt_passive", "nt_cdr_oae", "nt_cdr_dor"),
            "split the releases over several runs",
        ),
        (
            "_his",
            _his(nt_passive=241),
            _his(nt_passive=242),
            ("wrt_passive",),
            "set ts_output_settings wrt_passive = .false.",
        ),
        (
            "_avg",
            _avg("", nt_passive=241),
            _avg("", nt_passive=242),
            ("marbl_tracers_to_write",),
            "name in marbl_tracers_to_write only the tracers to average",
        ),
        (
            "_rnd",
            _rnd(256),
            _rnd(257),
            ("do_random",),
            "set random_output_settings do_random = .false.",
        ),
    ],
)
def test_a_record_of_256_passes_and_one_of_257_raises(
    stream, at_limit, over, keys, remedy
):
    assert _variables(at_limit, stream) == 256
    check_gpu_record_sizes(at_limit, writers=1)

    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_record_sizes(over, writers=1)

    assert raised.value.rule == "gpu_record_sizes"
    assert raised.value.keys == keys
    message = str(raised.value)
    assert "at most 256 variables" in message
    assert f"{stream}: 257 variables = " in message
    assert remedy in message


@pytest.mark.parametrize(
    "switches, cdr_source, expected",
    [
        ({}, True, 0),
        ({"wrt_tracers": True}, False, 11),
        ({"wrt_tracers": True, "wrt_alk": False}, False, 8),
        ({"wrt_tracers": True, "wrt_dic": False}, False, 3),
        ({"wrt_thickness_weighted": True}, False, 11),
        ({"wrt_thickness_weighted": True, "wrt_cdr_lite_avg": True}, False, 22),
        ({"wrt_vertical_integrals": True}, False, 11),
        ({"wrt_sources": True}, True, 8),
        ({"wrt_sources": True, "wrt_alk": False}, True, 5),
        ({"wrt_sources": True, "wrt_dic": False}, True, 3),
        ({"wrt_sources": True}, False, 0),
        ({"wrt_gas_exchange": True}, False, 8),
        ({"wrt_gas_exchange": True, "wrt_dic": False}, False, 0),
        (
            {
                "wrt_tracers": True,
                "wrt_thickness_weighted": True,
                "wrt_cdr_lite_avg": True,
                "wrt_vertical_integrals": True,
                "wrt_sources": True,
                "wrt_gas_exchange": True,
            },
            True,
            60,
        ),
    ],
)
def test_each_cdr_lite_switch_counts(switches, cdr_source, expected):
    settings = _merge(
        _cdrtrc(**switches), {"cdr_frc_settings": {"cdr_source": cdr_source}}
    )
    assert _variables(settings, "_cdrtrc") == expected


@pytest.mark.parametrize(
    "extra, expected",
    [
        ({}, 17),
        ({"param_settings": {"nt_passive": 3}}, 20),
        ({"param_settings": {"nt_passive": -4}}, 17),
        ({"param_settings": {"nt_cdr_oae": 2}}, 21),
        ({"param_settings": {"nt_cdr_dor": 5}}, 22),
        ({"param_settings": {"nt_bgc": 32}}, 17),
        (
            {
                "param_settings": {"nt_bgc": 32},
                "marbl_biogeochemistry_settings": {"use_marbl": True},
            },
            53,
        ),
        ({"implicit_fs": {"fs_mode": "implicit"}}, 24),
        ({"implicit_fs": {"fs_mode": "split"}}, 17),
        ({"river_frc_settings": {"river_source": True}}, 19),
        ({"calc_pflx_settings": {"calc_pflx": True}}, 20),
        ({"sponge_tune_settings": {"apply_sponge_tune": True}}, 21),
    ],
)
def test_each_restart_contribution_counts(extra, expected):
    assert _variables(_merge(_rst(), extra), "_rst") == expected


@pytest.mark.parametrize(
    "group, key",
    [
        *(
            ("basic_output_settings", f"wrt_{field}")
            for field in [
                "z",
                "ub",
                "vb",
                "u",
                "v",
                "r",
                "o",
                "w",
                "akv",
                "akt",
                "aks",
                "hbls",
                "hbbl",
            ]
        ),
        ("ts_output_settings", "wrt_temp"),
        ("ts_output_settings", "wrt_salt"),
    ],
)
def test_each_history_switch_counts_one(group, key):
    assert _variables(_his(), "_his") == 15
    assert _variables(_merge(_his(), {group: {key: False}}), "_his") == 14


def test_history_tracers_follow_wrt_passive_and_leave_out_marbl():
    settings = _merge(
        _his(nt_passive=3, nt_cdr_oae=2, nt_cdr_dor=5, nt_bgc=32),
        {"marbl_biogeochemistry_settings": {"use_marbl": True}},
    )
    assert _variables(settings, "_his") == 27
    settings["ts_output_settings"] = {"wrt_passive": False}
    assert _variables(settings, "_his") == 15


@pytest.mark.parametrize(
    "names, use_marbl, averaged_ts, expected",
    [
        ("", True, True, 20),
        ([], True, False, 20),
        (["ALK", "DIC"], True, True, 15),
        (["ALK"], True, False, 13),
        (["temp"], True, False, 14),
        (["salt", "temp"], True, False, 15),
        ("passive_tracer1", True, False, 14),
        (["CDR_OAE_ALK1", "passive_tracer2", "CDR_DOR_DIC9"], True, False, 15),
        (["CDR_OAE_DIC1", "", "passive_tracer1"], True, False, 14),
        ("", False, True, 15),
        ("", False, False, 13),
    ],
)
def test_averaged_tracers_follow_the_marbl_list(
    names, use_marbl, averaged_ts, expected
):
    settings = _avg(
        names,
        use_marbl=use_marbl,
        ts={"wrt_avg_temp": averaged_ts, "wrt_avg_salt": averaged_ts},
        nt_passive=3,
        nt_cdr_oae=1,
    )
    assert _variables(settings, "_avg") == expected


def test_each_average_field_switch_counts_one():
    settings = _merge(
        _avg("", use_marbl=False), {"basic_output_settings": {"wrt_avg_w": False}}
    )
    assert _variables(settings, "_avg") == 14


def test_a_namelist_with_no_output_switched_on_has_no_records():
    assert gpu_records({}, writers=1) == ()


def test_left_out_switches_take_the_gpu_model_defaults():
    """The model's CDR_LITE field switches default off, its tracer selectors on."""
    assert _variables(_cdrtrc(3, 4), "_cdrtrc") == 0
    assert _variables(_cdrtrc(3, 0, wrt_tracers=True), "_cdrtrc") == 6


def test_parts_name_the_switches_and_sum_to_the_total():
    settings = _cdrtrc(
        55,
        0,
        wrt_tracers=True,
        wrt_thickness_weighted=True,
        wrt_vertical_integrals=True,
    )
    (record,) = gpu_records(settings, writers=1)
    assert record.parts == (
        ("wrt_tracers", 110),
        ("wrt_thickness_weighted", 110),
        ("wrt_vertical_integrals", 110),
    )
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_record_sizes(settings, writers=1)
    assert (
        "_cdrtrc: 330 variables = 110 wrt_tracers + 110 wrt_thickness_weighted "
        "+ 110 wrt_vertical_integrals"
    ) in str(raised.value)
    assert raised.value.section == "cdr_lite_output_settings"


def test_without_writer_ranks_only_the_restart_is_unlimited():
    settings = _merge(_rst(nt_passive=300), _his(), _rnd(300))

    assert [r.stream for r in gpu_records(settings, writers=0)] == ["_his", "_rnd"]
    check_gpu_record_sizes(_rst(nt_passive=300), writers=0)
    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_record_sizes(settings, writers=0)
    assert "_rst" not in str(raised.value)
    assert "_his: 315 variables" in str(raised.value)


def test_one_error_lists_every_oversized_record_and_names_the_first():
    settings = _merge(_rst(nt_passive=300), _his(), _rnd(300))

    with pytest.raises(NamelistConsistencyError) as raised:
        check_gpu_record_sizes(settings, writers=1)

    message = str(raised.value)
    for stream in ("_rst: 317", "_his: 315", "_rnd: 300"):
        assert f"{stream} variables" in message
    assert raised.value.section == "param_settings"


def test_a_live_namelist_counts_like_its_mapping():
    nml = RomsNamelistV0_18_0.read(V0_17_0_NAMELIST)
    nml.param_settings.nt_passive = 3
    nml.param_settings.nt_cdr_oae = 2
    nml.param_settings.nt_cdr_dor = 1
    nml.basic_output_settings.wrt_file_his = True
    nml.basic_output_settings.wrt_file_rst = True
    nml.basic_output_settings.wrt_file_avg = True
    nml.cdr_frc_settings.cdr_forcing_type = "parameterized"
    nml.cdr_frc_settings.cdr_source = True
    nml.cdr_lite_output_settings.do_cdr_lite_output = True
    nml.cdr_lite_output_settings.wrt_tracers = True
    nml.cdr_lite_output_settings.wrt_sources = True
    nml.river_frc_settings.river_source = True
    nml.calc_pflx_settings.pflx_timescale = 86400.0
    nml.calc_pflx_settings.calc_pflx = True
    nml.sponge_tune_settings.apply_sponge_tune = True
    nml.implicit_fs.fs_mode = "implicit"
    nml.random_output_settings.do_random = True

    records = gpu_records(nml, writers=1)

    assert {r.stream: r.variables for r in records} == {
        "_cdrtrc": 8,
        "_rst": 41,
        "_his": 23,
        "_avg": 15,
        "_rnd": 3,
    }
    assert gpu_records(nml.model_dump(), writers=1) == records


def _restart(nx: int = 100, ny: int = 50, nz: int = 5000, **param) -> dict:
    """A run of one tile that writes a restart a day, in steps of ten minutes."""
    return {
        "param_settings": {"llm": nx, "mmm": ny, "nz": nz, **param},
        "basic_output_settings": {"wrt_file_rst": True, "output_period_rst": 86400.0},
        "time_stepping": {"dt": 600.0},
    }


def _restart_check(settings, schema=V0_3_1, **run) -> str:
    """Check a run of one tile and one writer; `run` changes the arguments."""
    arguments: dict[str, Any] = {
        "tiles": (1, 1),
        "nodes": 1,
        "writers": 1,
        "grid": None,
        "seconds": 86400.0,
    }
    return check_gpu_restart_size(settings, schema=schema, **(arguments | run))


# 102 x 52 = 5,304 points: 25 2-D fields, 4 edge lines of 104 values, and 64 values
_FLAT_NUMBERS = 25 * 5304 + 4 * 104 + 64


@pytest.mark.parametrize(
    ("settings", "fields_3d"),
    [
        # u, v, temp, and salt; two for MARBL's pH; then the tracers
        (_restart(nt_passive=100), 6 + 100),
        (_restart(nt_cdr_oae=40, nt_cdr_dor=5), 6 + 85),
        (
            _merge(
                _restart(nt_bgc=32, nt_cdr_oae=40),
                {"marbl_biogeochemistry_settings": {"use_marbl": True}},
            ),
            6 + 112,
        ),
        (
            _merge(
                _restart(nt_passive=100), {"calc_pflx_settings": {"calc_pflx": True}}
            ),
            6 + 100 + 3,
        ),
    ],
    ids=["passive", "cdr-lite", "marbl", "pressure-fluxes"],
)
def test_the_restart_size_counts_the_run_s_fields(settings, fields_3d):
    """The number in the error is the model's own count for the tile."""
    with pytest.raises(NamelistConsistencyError) as raised:
        _restart_check(settings)

    numbers = _FLAT_NUMBERS + fields_3d * 5304 * 5000
    assert f"needs {numbers:,}, " in str(raised.value)
    assert raised.value.rule == "gpu_restart_size"
    assert raised.value.section == "tile_settings"


def test_a_periodic_grid_has_no_boundary_points():
    """100 x 52 points when it is periodic along x."""
    settings = _merge(
        _restart(nt_passive=100), {"boundary_settings": {"ew_periodic": True}}
    )

    with pytest.raises(NamelistConsistencyError) as raised:
        _restart_check(settings)

    numbers = 25 * 5200 + 106 * 5200 * 5000 + 4 * 102 + 64
    assert f"needs {numbers:,}, " in str(raised.value)


@pytest.mark.parametrize(
    ("change", "run"),
    [
        ({"basic_output_settings": {"wrt_file_rst": False}}, {}),
        ({}, {"writers": 0}),
        # the first record is written a step before the day is over
        ({}, {"seconds": 86400.0 - 1200.0}),
    ],
    ids=["no-restarts", "no-writers", "shorter-than-the-period"],
)
def test_a_run_that_stages_no_restart_is_not_refused(change, run):
    """Whatever its size, and without a warning: there is nothing to check."""
    settings = _merge(_restart(nt_passive=100), change)

    assert _restart_check(settings, **run) == ""


@pytest.mark.parametrize("seconds", [86400.0 - 600.0, 86400.0])
def test_a_run_that_reaches_a_restart_is_refused(seconds):
    """Also one that ends a step before the restart is due."""
    with pytest.raises(NamelistConsistencyError, match="first restart"):
        _restart_check(_restart(nt_passive=100), seconds=seconds)


def test_a_run_of_unknown_length_is_not_refused():
    """It may end before its first restart; one that fits needs no length."""
    unknown = _restart_check(_restart(nt_passive=100), seconds=None)

    assert unknown.startswith("its length is not known, and if it reaches a restart")
    assert "of the limit" in unknown
    assert _restart_check(_restart(nz=100), seconds=None) == ""


def test_marbl_tracers_take_twice_the_memory(tmp_path):
    """The model holds them in 8 bytes, which can move the ``wet`` cuts: a tile of
    2,500 wet cells with 112 tracers needs 40.2 GB with MARBL and 23.5 without.
    """
    grid = tmp_path / "grid.nc"
    mask = (("eta_rho", "xi_rho"), np.ones((52, 102)))
    xr.Dataset({"mask_rho": mask}).to_netcdf(grid)
    marbl = _merge(
        _restart(nt_bgc=32, nt_cdr_oae=40),
        {"marbl_biogeochemistry_settings": {"use_marbl": True}},
    )
    run = {"tiles": (2, 1), "grid": str(grid)}

    assert _restart_check(_restart(nt_cdr_oae=40, nt_passive=32), **run) == ""
    assert "it estimates 40.2 GB" in _restart_check(marbl, **run)


def test_a_run_of_unknown_time_step_is_taken_to_reach_a_restart():
    """Without `dt`, whether a run ends a step before its restart cannot be told."""
    settings = _restart(nt_passive=100) | {"time_stepping": {}}

    with pytest.raises(NamelistConsistencyError, match="first restart"):
        _restart_check(settings, seconds=3600.0)


def test_a_tracer_that_mirrors_the_salinity_is_counted():
    """The model adds it when `nt_passive` is zero (``read_passive_namelist``)."""
    mirror = {"passive_tracers": {"init_mode": "mirror_salt"}}

    def count(settings) -> int:
        return sum(count for _, count in gpu_passive_tracers(settings))

    assert count(_restart()) == 0
    assert count(_merge(_restart(), mirror)) == 1
    assert count(_merge(_restart(nt_passive=3), mirror)) == 3


@pytest.mark.parametrize(
    ("settings", "run", "why"),
    [
        (_merge(_restart(), {"param_settings": {"llm": None}}), {}, "size of its grid"),
        (_restart(nt_passive=50), {"uncounted": "in a file"}, "in a file"),
        (_restart(nt_passive=100), {"schema": V0_1_3}, "releases before 0.2.0"),
        (
            _merge(_restart(), {"tile_settings": {"tile_balance": "even"}}),
            {},
            "tile_settings are not valid",
        ),
        (_restart(nt_passive=100), {"tiles": (2, 1)}, "yet to be made"),
    ],
    ids=["no-size", "uncounted-tracers", "old-release", "bad-settings", "no-grid"],
)
def test_a_restart_that_cannot_be_judged_is_said_to_be(settings, run, why):
    """The reason is returned for the caller to show."""
    assert why in _restart_check(settings, **run)


@pytest.mark.parametrize("run", [{"uncounted": "in a file"}, {"schema": V0_1_3}])
def test_uncounted_tracers_do_not_matter_to_a_small_grid(run):
    """Even the most tracers the model runs would fit."""
    assert _restart_check(_restart(nz=100), **run) == ""


def test_too_many_known_tracers_are_refused_whatever_the_others():
    """Those counted are the fewest the run has, and the error says so."""
    with pytest.raises(NamelistConsistencyError, match="more tracers .* in a file"):
        _restart_check(_restart(nt_passive=100), uncounted="in a file")


def test_a_live_namelist_has_the_restart_of_its_mapping(v0_2_0_namelist):
    """The check reads a namelist and its dump alike, `tile_settings` included."""
    nml = v0_2_0_namelist
    nml.param_settings.llm, nml.param_settings.mmm = 200, 50
    nml.param_settings.nz, nml.param_settings.nt_passive = 5000, 100
    nml.basic_output_settings.wrt_file_rst = True
    nml.tile_settings.tile_balance = "explicit"
    nml.tile_settings.tile_xcut = [120]

    messages = []
    for settings in (nml, nml.model_dump()):
        with pytest.raises(NamelistConsistencyError) as raised:
            _restart_check(settings, schema=V0_2_0, tiles=(2, 1))
        messages.append(str(raised.value))

    assert "cells 1 to 120 along x" in messages[0]
    assert messages[0] == messages[1]
