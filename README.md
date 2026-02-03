# PALM Sync Tool

A high-performance synchronization and merging tool for PALM (Parallelized Large-Eddy Simulation Model) simulation output data. Designed for efficiently transferring simulation data from HPC clusters (e.g., ARCHER2) to local storage with automatic NetCDF file merging.

## Features

- **Parallel File Synchronization**: Multi-threaded file copying with configurable worker pools
- **NetCDF Merging**: Automatically merge chunked output files (e.g., `case_3d.000.nc`, `case_3d.001.nc`) into single files
- **RESTART File Management**: Selective synchronization of restart files with flexible selection modes
- **File Group Filtering**: Granular control over which output types to sync/merge (3d, av_xy, etc.)
- **Atomic Operations**: Safe file operations with integrity verification
- **Corruption Detection**: NetCDF-specific validation at multiple levels
- **Rich Progress Display**: Beautiful terminal output with progress bars and status tables
- **Continuous Monitoring**: Watch mode for ongoing simulations
- **Graceful Shutdown**: Handle SIGINT/SIGTERM for safe interruption

## Prerequisites

- Python 3.8+
- Access to PALM simulation output (mounted filesystem or network share)
- SSHFS or other network filesystem tools for remote mounting

### Required Packages

```bash
pip install xarray dask netcdf4 psutil rich pyyaml numpy
```

### Setting Up HPC Mount Points

Before running PALM Sync, you must mount your HPC cluster's filesystem locally. This section covers common mounting methods for various HPC systems.

#### Option 1: SSHFS (Recommended)

SSHFS mounts a remote directory over SSH. This is the most portable and secure method.

**Install SSHFS:**
```bash
# Ubuntu/Debian
sudo apt install sshfs

# macOS (requires macFUSE)
brew install macfuse
brew install sshfs

# Fedora/RHEL
sudo dnf install fuse-sshfs
```

**Create mount point and mount:**
```bash
# Create local mount directory
sudo mkdir -p /mnt/hpc_mount
sudo chown $USER:$USER /mnt/hpc_mount

# Mount the remote filesystem
sshfs username@login.hpc.example.ac.uk:/work/project/username /mnt/hpc_mount \
    -o reconnect \
    -o ServerAliveInterval=15 \
    -o ServerAliveCountMax=3 \
    -o follow_symlinks

# Verify the mount
ls /mnt/hpc_mount/palm/JOBS/
```

**SSHFS Options Explained:**
| Option | Purpose |
|--------|---------|
| `-o reconnect` | Automatically reconnect if connection drops |
| `-o ServerAliveInterval=15` | Send keepalive every 15 seconds |
| `-o ServerAliveCountMax=3` | Disconnect after 3 missed keepalives |
| `-o follow_symlinks` | Follow symbolic links on remote system |
| `-o cache=yes` | Enable caching for better performance |
| `-o kernel_cache` | Enable kernel-level caching |
| `-o compression=no` | Disable compression (faster for fast networks) |

**Unmount when done:**
```bash
fusermount -u /mnt/hpc_mount
# or on macOS:
umount /mnt/hpc_mount
```

#### Option 2: ARCHER2-Specific Setup (UK National HPC)

ARCHER2 uses a specific directory structure. Here's how to set it up:

```bash
# Create mount point
sudo mkdir -p /mnt/archer2_mount
sudo chown $USER:$USER /mnt/archer2_mount

# Mount ARCHER2 work directory
sshfs username@login.archer2.ac.uk:/work/project/project/username /mnt/archer2_mount \
    -o reconnect \
    -o ServerAliveInterval=15 \
    -o follow_symlinks

# Your PALM directory structure will typically be:
# /mnt/archer2_mount/palm_25.10_merged/current_version/JOBS/case_name/
```

**ARCHER2 Path Structure:**
```
/work/project/project/username/
└── palm_25.10_merged/          # PALM installation
    └── current_version/
        ├── JOBS/               # Simulation jobs
        │   ├── case_001/
        │   └── case_002/
        └── tmp/                # Temporary/runtime files
            └── case_001/
                └── RESTART/    # Runtime restart files
```

#### Option 3: NFS Mount (Institutional Networks)

If your HPC exports directories via NFS:

```bash
# Install NFS client
sudo apt install nfs-common

# Create mount point
sudo mkdir -p /mnt/hpc_nfs

# Mount NFS share
sudo mount -t nfs hpc-server.institution.ac.uk:/export/work /mnt/hpc_nfs

# Add to /etc/fstab for persistent mounting
echo "hpc-server.institution.ac.uk:/export/work /mnt/hpc_nfs nfs defaults,_netdev 0 0" | sudo tee -a /etc/fstab
```

#### Option 4: Windows (WSL2)

When using Windows Subsystem for Linux:

```bash
# Inside WSL2, create mount point
sudo mkdir -p /mnt/hpc_mount

# Mount via SSHFS (install first: sudo apt install sshfs)
sshfs username@login.hpc.example.ac.uk:/work/username /mnt/hpc_mount

# For Windows drives, they're auto-mounted at /mnt/c, /mnt/d, etc.
# Use these paths in your destination config:
# destination:
#   base_path: "/mnt/d/simulations"
```

#### Verifying Your Mount

Before running PALM Sync, verify the mount is working:

```bash
# Check mount is active
mount | grep hpc_mount

# Verify PALM directory structure exists
ls -la /mnt/hpc_mount/palm*/current_version/JOBS/

# Check a specific case
ls -la /mnt/hpc_mount/palm_25.10_merged/current_version/JOBS/your_case/OUTPUT/

# Test read performance (optional)
time dd if=/mnt/hpc_mount/path/to/small/file of=/dev/null bs=1M
```

#### Automating Mount on Startup

**Using systemd (Linux):**

Create `/etc/systemd/system/hpc-mount.service`:
```ini
[Unit]
Description=Mount HPC filesystem via SSHFS
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
User=yourusername
ExecStart=/usr/bin/sshfs username@login.hpc.example.ac.uk:/work/project/username /mnt/hpc_mount -o reconnect,ServerAliveInterval=15,IdentityFile=/home/yourusername/.ssh/id_rsa
ExecStop=/usr/bin/fusermount -u /mnt/hpc_mount

[Install]
WantedBy=multi-user.target
```

Enable the service:
```bash
sudo systemctl enable hpc-mount.service
sudo systemctl start hpc-mount.service
```

#### Troubleshooting Mount Issues

| Issue | Solution |
|-------|----------|
| "Connection reset by peer" | Check SSH key authentication, verify network connectivity |
| "Transport endpoint not connected" | Unmount with `fusermount -uz /mnt/hpc_mount` and remount |
| Slow performance | Add `-o cache=yes,kernel_cache` options |
| "Permission denied" | Check remote directory permissions, verify SSH key |
| Mount hangs | Use `-o ServerAliveInterval=15,ServerAliveCountMax=3` |
| "Host key verification failed" | Run `ssh username@host` first to accept the key |

## Quick Start

1. **Mount your HPC filesystem** (see [Setting Up HPC Mount Points](#setting-up-hpc-mount-points) above):
```bash
# Example for SSHFS
mkdir -p /mnt/hpc_mount
sshfs username@login.hpc.example.ac.uk:/work/project/username /mnt/hpc_mount -o reconnect
```

2. **Copy and edit the example configuration:**
```bash
cp palm_sync_example_config.yaml my_config.yaml
```

3. **Update the key paths in your config:**
```yaml
source:
  mount_base: "/mnt/hpc_mount"              # Your mount point
  palm_base: "palm_25.10/current_version"   # PALM installation path
  jobs_dir: "JOBS"

destination:
  base_path: "/data/palm_simulations"       # Local storage location

simulation_cases:
  - "my_simulation_case"                    # Your case name(s)
```

4. **Run the sync:**
```bash
python palm_sync_v1.py -c my_config.yaml
```

5. **For ongoing simulations, use continuous mode:**
```bash
python palm_sync_v1.py -c my_config.yaml --continuous
```

See `palm_sync_example_config.yaml` for a fully documented configuration template with all available options explained.

## Usage

### Single Sync Run
```bash
python palm_sync_v1.py -c config.yaml
```

### Continuous Monitoring Mode
```bash
python palm_sync_v1.py -c config.yaml --continuous
```

### Sync Specific Cases
```bash
python palm_sync_v1.py -c config.yaml --cases case1 case2
```

### Verify Files Only (No Sync)
```bash
python palm_sync_v1.py -c config.yaml --verify-only
```

### Command Line Options

| Option | Description |
|--------|-------------|
| `-c, --config` | Path to configuration file (default: `palm_sync_config.yaml`) |
| `--continuous` | Run in continuous monitoring mode |
| `--merge-only` | Only perform merging operation (no sync) |
| `--cases` | Specific cases to sync (overrides config) |
| `--verify-only` | Only verify existing files without syncing |

## Configuration Reference

### Source Configuration

```yaml
source:
  mount_base: "/mnt/archer2_mount"      # Mount point for remote filesystem
  palm_base: "palm_25.10_merged/current_version"  # PALM installation path
  jobs_dir: "JOBS"                      # Jobs directory name
```

### Destination Configuration

```yaml
destination:
  base_path: "/mnt/f/phd/simulations"   # Local destination for synced files
```

### Simulation Cases

```yaml
simulation_cases:
  - "case_001"
  - "case_002"
```

### Sync Directories

```yaml
sync_directories:
  - "INPUT"       # Input configuration files
  - "LOG_FILES"   # Simulation logs
  - "MONITORING"  # Monitoring data
  - "OUTPUT"      # Simulation output (NetCDF files)
  - "RESTART"     # Restart files
```

### RESTART Sync Settings

Control which restart files are synchronized:

```yaml
restart_sync:
  enabled: true
  parent:
    mode: "all"          # Options: "all", "last", "list"
    file_list: ["003", "007", "011"]  # Used when mode is "list"
  child:
    mode: "last"         # Sync only the latest child restart file
    file_list: []
  advanced:
    parent_pattern: "{case}_d3d"      # Pattern for parent files
    child_pattern: "{case}_d3d_N02"   # Pattern for child (nested) files
    file_extension: ""
    source_dir: "RESTART"
    dest_dir: "RESTART"
```

**Modes:**
- `all`: Sync all restart files
- `last`: Sync only the most recent restart file
- `list`: Sync specific files by their numeric suffix

### OUTPUT File Group Control

Fine-grained control over which file groups are synced and merged:

```yaml
output_file_groups:
  parent:
    sync_mode: "all"      # Options: "all", "list"
    sync_list: []         # e.g., ["3d", "av_xy", "ts"]
    merge_mode: "list"
    merge_list: ["3d", "av_xy"]
  child:
    sync_mode: "all"
    sync_list: []
    merge_mode: "list"
    merge_list: ["3d"]
```

Common file groups in PALM output:
- `3d` - 3D instantaneous fields
- `av_3d` - 3D time-averaged fields
- `xy`, `xz`, `yz` - 2D cross-section data
- `av_xy`, `av_xz`, `av_yz` - Time-averaged 2D cross-sections
- `ts` - Time series data
- `pr` - Profile data
- `sp` - Spectra data
- `surf` - Surface data
- `topo_surf` - Topography surface (static, not merged)

### Sync Settings

```yaml
sync:
  max_workers: 16              # Parallel workers for file copying
  batch_size: 50               # Files per batch
  large_file_threshold: 50     # MB threshold for buffered copying
  buffer_size: 32              # MB buffer for large file copies
  interval: 300                # Seconds between syncs (continuous mode)
  continuous_mode: false       # Enable continuous monitoring
  verify_integrity: false      # Checksum verification (slower)
  checksum_algorithm: "sha256" # Hash algorithm
  atomic_operations: true      # Safe atomic file operations
  skip_identical: true         # Skip unchanged files
```

### Merge Settings

```yaml
merge:
  enabled: true
  output_subdirectory: "merged_files"  # Subdirectory for merged output
  max_workers: 1                       # Workers (1 recommended for large files)
  chunk_size: "auto"                   # Dask chunk size strategy
  memory_limit: 8                      # GB per worker

  compression:
    complevel: 4        # 0-9, higher = smaller but slower
    zlib: true
    shuffle: true
    fletcher32: false

  exclude_patterns:
    - "*_merged.nc"
    - "*.tmp"

  netcdf_validation:
    validation_level: "basic"  # "basic", "standard", "comprehensive"
    enabled: true

  incremental:
    enabled: true
    state_file: ".merge_state.json"
    detect_changes: true
    verify_output: true

  timeout_settings:
    base_timeout_minutes: 30
    minutes_per_gb: 10
    max_timeout_minutes: 600
```

### Resource Limits

```yaml
resources:
  max_cpu_percent: 85      # Pause if CPU exceeds this
  max_memory_percent: 80   # Pause if memory exceeds this
  nice_level: 5            # Process priority (-20 to 19)
  io_priority_class: 2     # 0=none, 1=real-time, 2=best-effort, 3=idle

  disk_monitoring:
    min_free_percent: 10   # Warning threshold
    min_free_gb: 50        # Stop threshold
```

### Logging Configuration

```yaml
logging:
  level: "INFO"            # DEBUG, INFO, WARNING, ERROR, CRITICAL
  file: "palm_sync.log"
  max_size: 1000           # MB
  backup_count: 10
  format: "%(asctime)s - %(name)s - %(levelname)s - [%(funcName)s:%(lineno)d] - %(message)s"
```

### Error Handling

```yaml
error_handling:
  max_retries: 5
  retry_delay: 5           # Seconds (exponential backoff)
  continue_on_error: true
  error_log: "sync_errors.log"

  corruption_handling:
    enabled: true
    action: "retry"        # "skip", "retry", "quarantine"
    quarantine_dir: "corrupted_files"
    max_attempts: 3
```

## PALM File Structure

### Directory Layout

```
JOBS/
└── case_name/
    ├── INPUT/           # Simulation configuration
    │   └── case_name_p3d
    ├── LOG_FILES/       # Run logs
    ├── MONITORING/      # Monitoring data
    ├── OUTPUT/          # NetCDF output files
    │   ├── case_name_3d.000.nc
    │   ├── case_name_3d.001.nc
    │   ├── case_name_av_xy.000.nc
    │   └── merged_files/  # Created by palm_sync
    │       └── case_name_3d_merged.nc
    └── RESTART/         # Restart files for continuation
        ├── case_name_d3d.000
        ├── case_name_d3d.001
        └── case_name_d3d_N02.000  # Nested domain
```

### File Naming Conventions

**Output files:**
- `{case}_{type}.{NNN}.nc` - Parent domain output
- `{case}_{type}_N02.{NNN}.nc` - Child/nested domain output

**Restart files:**
- `{case}_d3d.{NNN}` - Parent domain restart
- `{case}_d3d_N02.{NNN}` - Child domain restart

Where `NNN` is a zero-padded sequence number (000, 001, 002, ...).

### Parent vs Child Domains

PALM supports nested domains for higher resolution in specific areas:
- **Parent domain**: Main simulation domain (files without `_N02` suffix)
- **Child domain (N02)**: Nested higher-resolution domain (files with `_N02` suffix)

## Architecture

### Data Flow

```
Source (HPC)                    Local Destination
    │                                   │
    ▼                                   ▼
┌─────────────────┐            ┌─────────────────┐
│  JOBS/case/     │            │  cases/case/    │
│  ├── INPUT      │───sync────▶│  ├── INPUT      │
│  ├── OUTPUT     │            │  ├── OUTPUT     │
│  │   ├── *.nc   │            │  │   ├── *.nc   │
│  │   └── ...    │            │  │   └── merged/│
│  └── RESTART    │            │  │       └── *_merged.nc
│      └── *_d3d  │            │  └── RESTART    │
└─────────────────┘            └─────────────────┘
                                       │
                                       ▼
                               ┌───────────────┐
                               │ Merge Process │
                               │ (xarray/dask) │
                               └───────────────┘
```

### Class Structure

```
palm_sync_v1.py
├── FileInfo          # Dataclass: file sync metadata
├── MergeInfo         # Dataclass: merge operation metadata
├── MergeState        # Dataclass: incremental merge state
├── FileOperationError     # Custom exception
├── CorruptionDetectedError # Custom exception
└── PALMSyncTool      # Main synchronization class
    ├── __init__()
    ├── setup_logging()
    ├── setup_paths()
    ├── _load_config()
    ├── _configure_dask()
    │
    │ # File Group Handling
    ├── _extract_file_group()
    ├── _should_sync_file_group()
    ├── _should_merge_file_group()
    │
    │ # Sync Operations
    ├── get_files_to_sync()
    ├── get_restart_files_to_sync()
    ├── sync_files_parallel()
    ├── atomic_file_copy()
    │
    │ # Merge Operations
    ├── get_merge_groups()
    ├── merge_netcdf_files_optimized()
    ├── merge_case_files()
    │
    │ # Validation
    ├── verify_netcdf_file()
    ├── fast_netcdf_check()
    ├── verify_file_integrity()
    ├── calculate_checksum()
    │
    │ # State Management
    ├── _load_merge_state()
    ├── _save_merge_state()
    │
    │ # Main Entry Points
    ├── sync_case()
    ├── run_sync()
    └── run_continuous()
```

### Key Methods

| Method | Location | Purpose |
|--------|----------|---------|
| `atomic_file_copy()` | Line 610 | Safe file copying with temp file and atomic rename |
| `get_files_to_sync()` | Line 660 | Determine which files need synchronization |
| `sync_files_parallel()` | Line 964 | Multi-threaded file sync with progress tracking |
| `merge_netcdf_files_optimized()` | Line 1122 | Merge NetCDF files using xarray/dask |
| `verify_netcdf_file()` | Line 499 | Multi-level NetCDF validation |
| `_extract_file_group()` | Line 211 | Parse file names to determine group membership |

## Troubleshooting

### Common Issues

**Source path does not exist**
```
ValueError: Source path does not exist: /mnt/archer2_mount/...
```
Ensure the remote filesystem is mounted before running the sync.

**Memory errors during merge**
```
MemoryError: Unable to allocate...
```
Reduce `merge.max_workers` to 1 and/or decrease `merge.memory_limit`.

**Merge timeout**
```
Failed to merge case_3d after 1800.0s
```
Increase `merge.timeout_settings.max_timeout_minutes` for large files.

**Corrupted NetCDF files**
```
NetCDF validation failed: ...
```
The tool will automatically retry or quarantine corrupted files based on `error_handling.corruption_handling` settings.

### Log Files

| Log File | Contents |
|----------|----------|
| `palm_sync.log` | Main operation log |
| `sync_errors.log` | Error details |
| `sync_metrics.json` | Performance metrics history |
| `.merge_state.json` | Incremental merge state |

### Debug Mode

Enable verbose output:
```yaml
debug:
  enabled: true
  verbose: true
```

Or set logging level:
```yaml
logging:
  level: "DEBUG"
```

### Performance Tuning

**For faster sync (less verification):**
```yaml
sync:
  verify_integrity: false
  fast_source_validation: true
```

**For slower but safer sync:**
```yaml
sync:
  verify_integrity: true
  checksum_algorithm: "sha256"
```

**For large files (>10GB):**
```yaml
merge:
  max_workers: 1
  memory_limit: 16
  timeout_settings:
    max_timeout_minutes: 600
```

## Example Configuration

A minimal working configuration:

```yaml
source:
  mount_base: "/mnt/hpc"
  palm_base: "palm/current"
  jobs_dir: "JOBS"

destination:
  base_path: "/data/simulations"

simulation_cases:
  - "urban_study_001"

sync_directories:
  - "OUTPUT"

restart_sync:
  enabled: false

output_file_groups:
  parent:
    sync_mode: "all"
    merge_mode: "all"
  child:
    sync_mode: "all"
    merge_mode: "all"

sync:
  max_workers: 8
  continuous_mode: false

merge:
  enabled: true
  output_subdirectory: "merged_files"
  max_workers: 1

logging:
  level: "INFO"
  file: "palm_sync.log"
  max_size: 100
  backup_count: 3
  format: "%(asctime)s - %(levelname)s - %(message)s"

error_handling:
  max_retries: 3
  continue_on_error: true

resources:
  max_cpu_percent: 90
  max_memory_percent: 85

monitoring:
  enabled: true
  metrics_file: "sync_metrics.json"
```

## License

This tool is provided as-is for PALM simulation data management.

## Version History

- **3.1.0** - Optimized merge implementation with simplified processing
- **3.0.0** - Added file group filtering, RESTART sync modes
- **2.0.0** - Added incremental merging, corruption detection
- **1.0.0** - Initial release
