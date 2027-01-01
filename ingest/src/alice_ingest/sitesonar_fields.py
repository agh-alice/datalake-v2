"""What of a Site Sonar file is read: this list and nothing else (sitesonar.py).

The environment of a host can hold credentials and names of users, so a field is read only when it is named here. A new
field of CERN's is counted and its name said, and stays out until somebody adds it.

Names are written as the columns are named: small letters, and everything that is not a-z or 0-9 as `_`. A column is
`<test>__<field>`. Made from the files of 29 to 31 December 2026; fields that fewer than some 20 of 8,000 hosts had are
not on the list.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ListOf:
    """A list, kept as JSON text. Without keys: of plain values. With keys: of objects, of which these are kept. `long`:
    one of the long lists of flags, which has 4,096 signs in all where a text has 256."""

    keys: tuple[str, ...] = ()
    long: bool = False


@dataclass(frozen=True)
class OneOf:
    """A text that is one of these words."""

    words: tuple[str, ...]


# The types of the columns. A value that does not fit is NULL and counted. A text is one line of at most 256 signs.
WHOLE = "whole number"  # 64 bits; also "12" and 12.0
DECIMAL = "decimal"  # also whole numbers, and "1.5"
YES_NO = "yes/no"  # also the words true, false, yes, no
TEXT = "text"  # also a number or yes/no, as JSON writes it
FLAGS = "flags"  # a long list of flags written as one text: 4,096 signs in all, 256 a word

#: of the host itself, at the top of a line
TOP = {"host_id": WHOLE, "hostname": TEXT, "ce_name": TEXT, "last_updated": WHOLE}

#: a test says how it ended, and how long it took
RAN = {"exitcode": WHOLE, "execution_time": WHOLE}

_LIMITS = (
    "core_file_size", "cpu_time", "data_seg_size", "file_locks", "file_size", "max_locked_memory", "max_memory_size",
    "max_user_processes", "open_files", "pending_signals", "pipe_size", "posix_message_queues",
    "real_time_non_blocking_time", "real_time_priority", "scheduling_priority", "stack_size", "virtual_memory",
)  # fmt: skip

#: the lines of /proc/meminfo, in kB
_MEMINFO = (
    "active", "active_anon_", "active_file_", "anonhugepages", "anonpages", "balloon", "bounce", "buffers", "cached",
    "cmafree", "cmatotal", "commitlimit", "committed_as", "directmap1g", "directmap2m", "directmap4k", "dirty",
    "filehugepages", "filepmdmapped", "gpuactive", "gpureclaim", "hardwarecorrupted", "hugepagesize", "hugetlb",
    "inactive", "inactive_anon_", "inactive_file_", "kernelstack", "kreclaimable", "mapped", "memavailable", "memfree",
    "memtotal", "mlocked", "nfs_unstable", "pagetables", "percpu", "secpagetables", "shmem", "shmemhugepages",
    "shmempmdmapped", "slab", "sreclaimable", "sunreclaim", "swapcached", "swapfree", "swaptotal", "unaccepted",
    "unevictable", "vmallocchunk", "vmalloctotal", "vmallocused", "writeback", "writebacktmp", "zswap", "zswapped",
)  # fmt: skip

_OS_TEXTS = (
    "almalinux_mantisbt_project", "almalinux_mantisbt_project_version", "ansi_color", "bug_report_url",
    "centos_mantisbt_project", "centos_mantisbt_project_version", "cpe_name", "documentation_url", "home_url", "id",
    "id_like", "logo", "name", "platform_id", "pretty_name", "redhat_bugzilla_product",
    "redhat_bugzilla_product_version", "redhat_support_product", "redhat_support_product_version", "release_type",
    "rocky_support_product", "rocky_support_product_version", "support_end", "vendor_name", "vendor_url", "version",
    "version_id",
)  # fmt: skip

#: {test: {field: type}}
FIELDS: dict[str, dict] = {
    "batch_queue": {**RAN, "type": TEXT, "version": TEXT},
    "cgroups2_checking": {
        **RAN,
        "cgroupsv2_available": YES_NO,
        "cgroupsv2_controllers": TEXT,
        "cgroupsv2_running": YES_NO,
        "cgroupsv2_subslot": YES_NO,
    },
    "connectivity": {
        **RAN,
        "curl_ipv4_status": WHOLE,
        "curl_ipv6_status": WHOLE,
        "ipv4_icmp_status": WHOLE,
        "ipv6_icmp_status": WHOLE,
    },
    "container_enabled": {**RAN},
    "cpu_architecture": {**RAN, "numa_nodes": WHOLE, **{f"cpus_node{node}": TEXT for node in range(24)}},
    "cpu_info": {
        **RAN,
        "cpu_address_sizes": TEXT,
        "cpu_apicid": WHOLE,
        "cpu_bogomips": DECIMAL,  # two names that differ in capitals, one of them sends text
        "cpu_bugs": FLAGS,
        "cpu_cache_alignment": WHOLE,
        "cpu_cache_size": TEXT,
        "cpu_clflush_size": WHOLE,
        "cpu_core_id": WHOLE,
        "cpu_cores_per_socket_count": WHOLE,
        "cpu_cpu_architecture": WHOLE,
        "cpu_cpu_cores": WHOLE,  # the cores of one socket, not of the host
        "cpu_cpu_family": WHOLE,
        "cpu_cpu_implementer": TEXT,
        "cpu_cpu_mhz": DECIMAL,  # the clock at that moment, not the processor's speed
        "cpu_cpu_part": TEXT,
        "cpu_cpu_revision": WHOLE,
        "cpu_cpu_variant": TEXT,
        "cpu_cpuid_level": WHOLE,
        "cpu_features": FLAGS,
        "cpu_flags": ListOf(long=True),
        "cpu_fpu": YES_NO,
        "cpu_fpu_exception": YES_NO,
        "cpu_hyperthreading_enabled": YES_NO,
        "cpu_initial_apicid": WHOLE,
        "cpu_logical_cores_count": WHOLE,
        "cpu_microcode": TEXT,
        "cpu_model": WHOLE,
        "cpu_model_name": TEXT,
        "cpu_physical_cpus_count": WHOLE,
        "cpu_physical_id": WHOLE,
        "cpu_power_management": ListOf(),
        "cpu_processor": WHOLE,  # the index of the last logical processor, not a number of them
        "cpu_processor_count": WHOLE,  # the physical cores of the host, all sockets together
        "cpu_siblings": WHOLE,
        "cpu_stepping": WHOLE,
        "cpu_thread_per_core_count": WHOLE,
        "cpu_tlb_size": TEXT,
        "cpu_vendor_id": TEXT,
        "cpu_vmx_flags": FLAGS,
        "cpu_wp": YES_NO,
    },
    "cpulimit_checking": {**RAN, "access_period": WHOLE, "access_quota": WHOLE, "allocated_cpus": DECIMAL},
    "cpuset_checking": {
        **RAN,
        "cpu_amount": WHOLE,  # a number or an empty text
        "cpuset_cpus": TEXT,
        "cpuset_enabled": YES_NO,
        "cpuset_prefix": TEXT,
    },
    "cvmfs_cache_size": {**RAN, "cvmfs_cache_size": WHOLE},
    "cvmfs_version": {
        **RAN,
        "cvmfs_cache_refcount": TEXT,  # a yes/no word or a number
        "cvmfs_nfiles": WHOLE,
        "cvmfs_revision": WHOLE,
        "cvmfs_version": TEXT,
    },
    "detection": {**RAN},
    "disk_size": {**RAN, "alarming": WHOLE, "total_disk_per_core_gb": DECIMAL},
    "gcc_version": {**RAN, "gcc_version": TEXT},
    "generic": {**RAN},
    "get_jdl_cores": {**RAN, "alien_jdl_cpucores": WHOLE},
    "gpu": {**RAN, "gpus": ListOf(("count", "model", "vendor", "architecture"))},
    "isolcpus_checking": {**RAN, "isolated_cpus": TEXT},
    "jalien_version": {"compilationtimestamp": WHOLE, "githash": TEXT, "tag": TEXT},  # no RAN
    "lhcbmarks": {**RAN, "lhcbmarks": DECIMAL},  # whole numbers come without ".0"
    "linger": {**RAN, "lingering": OneOf(("DISABLED", "ENABLED", "UNKNOWN"))},
    "loop_devices": {**RAN, "max_loop_devices": WHOLE, "shared_loop_devices": YES_NO},
    "lsb_release": {**RAN, "lsb_release": TEXT},
    "max_namespaces": {**RAN, "max_namespaces": WHOLE},  # 2147483647 where there is no limit
    "memorylimit_checking": {
        **RAN,
        "condor_mem_binding": TEXT,
        "hard_limit_ulimit": TEXT,
        "ram_limit": TEXT,
        "ram_swap_limit": TEXT,
        "slurm_mem_binding": TEXT,
        "soft_limit_cgroups": TEXT,
        "soft_limit_ulimit": TEXT,
    },
    "os": {**RAN, **{f"os_{name}": TEXT for name in _OS_TEXTS}},
    "overlay": {**RAN, "overlay_enabled": TEXT},
    "podman": {**RAN, "podman_cvmfs_supported": YES_NO, "podman_local_supported": YES_NO},
    "processes_visibility": {**RAN, "users_count": WHOLE},  # how many, not who
    "profiling_checking": {
        **RAN,
        "perf_event_paranoid": WHOLE,
        "ptrace_scope": WHOLE,
        "vtune_profiling_enabled": YES_NO,
    },
    "ram_info": {
        **RAN,
        "ram_hugepages_free": WHOLE,
        "ram_hugepages_rsvd": WHOLE,
        "ram_hugepages_surp": WHOLE,
        "ram_hugepages_total": WHOLE,
        "swappiness": WHOLE,
        **{f"ram_kb_{name}": WHOLE for name in _MEMINFO},
    },
    "running_container": {**RAN, "running_in": TEXT},
    "singularity_debug": {
        **RAN,
        "singularity_cgroups2_supported": YES_NO,
        "singularity_cvmfs_supported": YES_NO,
        "singularity_local_supported": YES_NO,
    },
    "taskset_other_processes": {**RAN, "entry_count": WHOLE, "percentage_pinned_cpus": DECIMAL},
    "taskset_own_process": {
        **RAN,
        "percentage_pinned": DECIMAL,  # a number of processors, no percentage
        "taskset": TEXT,
        "using_pinning": WHOLE,
    },
    "ulimit": {
        **RAN,
        "ulimit_filemax": WHOLE,
        "ulimit_nropen": WHOLE,
        **{f"ulimit_{kind}_{name}": WHOLE for kind in ("current", "hard") for name in _LIMITS},
    },
    "uname": {**RAN},
    "underlay": {**RAN, "underlay_enabled": YES_NO},
    "virtualization": {**RAN, "hypervisor_vendor_": TEXT, "virtualization_": TEXT, "virtualization_type_": TEXT},
    "vulnerabilities": {**RAN, "kernel_vulnerabilities": ListOf(("name", "output"), long=True)},
    "wlcg_metapackage": {**RAN, "wclg_metapackage": TEXT},  # "wclg": as CERN spells it
}

# What is known and left out. What is here is not read, not counted as unknown and never said, so that `fields_unknown`
# tells when CERN sends something new. A test of LEFT_OUT_TESTS is not looked into at all, whatever FIELDS says: no
# value and no name of its fields is touched, and taking one off would make its names candidates for the log. The
# fields and prefixes below matter for tests of FIELDS only, not for the keys of objects in a list.
LEFT_OUT_TOP = frozenset({"addr"})
#: whole tests
LEFT_OUT_TESTS = frozenset({"env", "ipv6counters", "longlived_procs", "home", "tmp", "dmi"})
LEFT_OUT_FIELDS = {
    "container_enabled": {"mpich_smp_single_copy_mode"},
    "cpulimit_checking": {"cgroup", "accounting"},
    "cpuset_checking": {"cpuset_cgroup"},
    "disk_size": {"all_filesystems", "our_filesystem"},
    "jalien_version": {"compilinghostname", "tagfromenv"},  # the second comes from the environment
    "lhcbmarks": {"error"},
    "loop_devices": {
        "__allow_to_share_same_images_associated_with_loop_devices_to_minimize_loop",
        "__set_the_maximum_number_of_loop_devices_that_singularity_should_ever_attempt",
    },
    "memorylimit_checking": {"condor_job_classad_contents", "condor_machine_classad_contents", "cgroup", "accounting"},
    "os": {"os_privacy_policy_url", "os_support_url", "os_ubuntu_codename", "os_version_codename"},
    "ram_info": {"ram_kb_shadowcallstack"},
    "taskset_other_processes": {"entries"},
    "uname": {"uname"},
    "vulnerabilities": {"kernel_flags"},  # a command line, as free as a text can be
}
#: whatever starts like this
LEFT_OUT_PREFIXES = {"container_enabled": ("singularity",), "generic": ("security_",)}
