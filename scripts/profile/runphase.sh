# Run-phase placement for profile windows, shared by the runners that
# profile a YCSB run (source it). The harness prints "] load:" when the
# load ends, then settles (no marker), then spawns the run phase's client
# threads. rp_wait waits for the marker, then for those threads as a cue
# to start tracing; the cue is not trusted: runphase.py places the traced
# window afterwards from the harness's own times (the row's settle_secs
# and run secs, counted from the marker) and from the tracer's own start
# and end lines, and stops the script if the window is not inside the run
# phase or shows the load's signature (any fsync, or more than 200 writes).
#
# rp_alive <pid>: the harness is running. kill -0 alone is not enough: a
# child that exited stays a zombie until the runner waits for it, and
# kill -0 succeeds on a zombie, so a harness that died before its marker
# would leave the wait loops spinning forever.
rp_alive() {
  kill -0 "$1" 2>/dev/null && [ "$(ps -o stat= -p "$1" 2>/dev/null | cut -c1)" != Z ]
}

# rp_wait <pid> <file the harness's stderr goes to> <client threads>
# sets RP_TLOAD (when the marker was seen) and RP_TCUE.
rp_wait() {
  local pid=$1 f=$2 th=$3 n0
  until grep -q '\] load:' "$f" 2>/dev/null; do sleep 0.05; rp_alive "$pid" || return 1; done
  RP_TLOAD=$(date +%s.%N)
  n0=$(ls "/proc/$pid/task" | wc -l)
  until [ "$(ls "/proc/$pid/task" 2>/dev/null | wc -l)" -ge $((n0 + th)) ]; do sleep 0.05; rp_alive "$pid" || return 1; done
  RP_TCUE=$(date +%s.%N)
  export RP_TLOAD RP_TCUE
}

# rp_wait_start <pid> <file the harness's stderr goes to>: for harnesses
# that print "] run: start" right before the run phase (PR 120 on): the
# same RP_TLOAD, and the run-start line as the cue instead of the client
# threads. The window is still placed by runphase.py from the harness's
# own times.
rp_wait_start() {
  local pid=$1 f=$2
  until grep -q '\] load:' "$f" 2>/dev/null; do sleep 0.05; rp_alive "$pid" || return 1; done
  RP_TLOAD=$(date +%s.%N)
  until grep -q '\] run: start' "$f" 2>/dev/null; do sleep 0.05; rp_alive "$pid" || return 1; done
  RP_TCUE=$(date +%s.%N)
  export RP_TLOAD RP_TCUE
}

# rp_bt_lines <pid> <window seconds>: bpftrace lines that print the traced
# window's wall-clock start and end and count the process's fsyncs and
# writes; append them to a script whose other probes end without exit().
rp_bt_lines() {
  local pid=$1 win=$2
  echo "BEGIN { printf(\"TRACE_START %s\\n\", strftime(\"%s.%f\", nsecs)); }"
  echo "tracepoint:syscalls:sys_enter_fsync,tracepoint:syscalls:sys_enter_fdatasync /pid == $pid/ { @rp_fsync = count(); }"
  echo "tracepoint:syscalls:sys_enter_write,tracepoint:syscalls:sys_enter_pwrite64,tracepoint:syscalls:sys_enter_writev,tracepoint:syscalls:sys_enter_pwritev /pid == $pid/ { @rp_write = count(); }"
  echo "interval:s:$win { printf(\"TRACE_END %s\\n\", strftime(\"%s.%f\", nsecs)); exit(); }"
}
