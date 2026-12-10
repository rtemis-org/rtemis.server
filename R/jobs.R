# jobs.R
# ::rtemis.server::
# 2026- EDG rtemis.org

# Job store and mirai integration for rtemislive.
# spec: rtemislive.md 6.4 (train), 6.6 (abort), 9 (progress), and 10 (state machine)
#
# A job lives inside a session's `jobs` sub-env, keyed by job_id. Each job
# is itself an env with:
#
#   id            character - `job-<hex16>`
#   session_id    character - owning session
#   type          character - "train" (later: "cluster", "decomp", ...)
#   params        list - original wire params (for inspection / job.list)
#   status        character - "pending" | "running" | "completed" |
#                              "failed" | "aborted"
#   submitted_at  POSIXct
#   started_at    POSIXct or NULL
#   ended_at      POSIXct or NULL
#   abort_requested_at  POSIXct or NULL - when an abort of the running job
#                 was requested
#   abort_cause   character or NULL - the cause the request gives
#   cause         character or NULL - what ended an aborted job: "request",
#                 "interrupt", "time_limit", or "shutdown"
#   mirai         mirai object - the async task handle
#   result        any or NULL - set on success
#   error         list or NULL - `{code, message}` of a failed job
#   progress      list - last known progress state (set by progress channel)
#
# Job state transitions and the host event loop
# ----------------------------------------------
# The host loop calls `check_job_resolved(job)` each tick. When mirai
# reports the task is resolved, `finalize_job()` is called
# to read the mirai's value, set timing fields, and transition status to
# `completed` / `failed` / `aborted`. The dispatcher then emits a
# `job.completed` / `job.failed` / `job.aborted` event to attached
# connections (or buffers it on the session).

# %% Identifiers -------------------------------------------------------------

#' Generate a job id
#'
#' Returns `job-<hex16>`.
#'
#' @return Character scalar.
#'
#' @author EDG
#' @keywords internal
#' @noRd
new_job_id <- function() {
  rtemis.core::check_dependencies("uuid")
  hex <- gsub("-", "", uuid::UUIDgenerate(use.time = TRUE), fixed = TRUE)
  paste0("job-", substr(hex, 1L, 16L))
}


# %% Submission --------------------------------------------------------------

#' Submit a new job
#'
#' Wraps `expr` in a task that:
#'
#' 1. Sets the daemon's job id to `job_id` with `.set_job_id()`, so the
#'    daemon-side `msg()` sink can attach it to forwarded messages.
#' 2. Restores the previous job id on exit.
#' 3. Evaluates `expr`.
#'
#' Variables referenced from inside `expr` must be supplied via `env` - a
#' named list - so mirai captures and serializes them to the daemon. The
#' job_id is injected automatically.
#'
#' If `count_active_jobs() < max_concurrent`, the job is launched
#' immediately and registered with `status = "running"`. Otherwise the
#' job waits for capacity (`status = "pending"`) with its wrapped expression
#' and env retained on the job env, to be launched later by
#' `promote_pending_jobs()` when slots free up.
#'
#' Jobs run on the daemons of the compute profile `.RTEMISLIVE_COMPUTE`, which
#' `serve()` starts.
#'
#' @param session Session env.
#' @param type Character. Job type - `"train"`, etc.
#' @param params List. Original wire params, retained for inspection.
#' @param expr Quoted expression. Body of the mirai task.
#' @param env Named list. Variables to inject into the mirai task.
#' @param max_concurrent Integer. Server-wide cap on concurrent jobs.
#'   Counted across all sessions. Passed down from `server$max_concurrent`.
#'
#' @return Job env.
#'
#' @author EDG
#' @keywords internal
#' @noRd
submit_job <- function(
  session,
  type,
  params,
  expr,
  env = list(),
  max_concurrent = 8L
) {
  rtemis.core::check_dependencies("mirai")
  if (!is.character(type) || length(type) != 1L || is.na(type)) {
    rtemis.core::abort("`type` must be a single character string.")
  }
  if (!is.list(env) || (length(env) > 0L && is.null(names(env)))) {
    rtemis.core::abort("`env` must be a (possibly empty) named list.")
  }

  job_id <- new_job_id()

  # The wrapped expression runs on a daemon. It installs the msg sink and
  # push socket on first use, then sets the job id for the duration of the
  # task; the daemon-side `msg()` sink reads it to tag forwarded messages. The
  # address travels with the job, so a replacement daemon needs no setup.
  wrapped <- bquote({
    rtemis.server::.ensure_daemon_sink(.(live[["rtemislive_progress_url"]]))
    prev <- rtemis.server::.set_job_id(.(job_id))
    on.exit(rtemis.server::.set_job_id(prev), add = TRUE)
    .(expr)
  })

  now <- Sys.time()
  job <- new.env(parent = emptyenv())
  job[["id"]] <- job_id
  job[["session_id"]] <- session[["id"]]
  job[["type"]] <- type
  job[["params"]] <- params
  job[["submitted_at"]] <- now
  job[["ended_at"]] <- NULL
  job[["abort_requested_at"]] <- NULL
  job[["abort_cause"]] <- NULL
  job[["cause"]] <- NULL
  job[["mirai"]] <- NULL
  job[["result"]] <- NULL
  job[["error"]] <- NULL
  job[["progress"]] <- list()
  job[["pending_expr"]] <- NULL
  job[["pending_env"]] <- NULL

  if (count_active_jobs() < max_concurrent) {
    job[["mirai"]] <- launch_job(wrapped, env)
    job[["status"]] <- "running"
    job[["started_at"]] <- now
  } else {
    job[["status"]] <- "pending"
    job[["started_at"]] <- NULL
    job[["pending_expr"]] <- wrapped
    job[["pending_env"]] <- env
  }

  session[["jobs"]][[job_id]] <- job
  touch_session(session)
  rtemis.core::info(
    "Job ",
    job_id,
    " submitted (",
    type,
    ", ",
    job[["status"]],
    ", session ",
    session[["id"]],
    ").",
    package = "rtemis.server"
  )
  job
}


#' Launch a job expression on the server's daemons
#'
#' @param expr Language: Body of the mirai task.
#' @param env Named list: Variables of the task.
#'
#' @return mirai object.
#'
#' @author EDG
#' @keywords internal
#' @noRd
launch_job <- function(expr, env) {
  do.call(
    mirai::mirai,
    c(list(.expr = expr, .compute = .RTEMISLIVE_COMPUTE), env)
  )
}


#' Register an uploaded `.rds` as a completed job
#'
#' The finalization step shared by `job.load` (single-shot) and
#' `job.load.end` (chunked, for a model too large for one WebSocket frame) --
#' whichever path got the bytes here, they converge on the same read,
#' validate, and register.
#'
#' The bytes are read with `readRDS()` from a temporary file, which decompresses
#' a file of `saveRDS()`; `unserialize()` of the raw vector does not. Rejected outright unless the object is a `Supervised` or
#' `SupervisedRes` result -- the same pair every downstream slice
#' (`summary_json`, `varimp_table`, `predictions_table`, ...) already accepts
#' (`serial.R`), a resampled/cross-validated fit being exactly as valid a
#' `train()` outcome as a single one. Failing here with one clear message
#' beats failing later inside whichever slice a client happens to ask for
#' first.
#'
#' `job[["type"]] <- "train"` rather than a distinct `"upload"` label: the
#' object is exactly what a real `train()` job would have produced, and
#' `type` is read only for display (`job_summary`) and `job.save`'s filename
#' fallback -- nothing branches on it in a way an upload would need to
#' differ from.
#'
#' @param session Session env.
#' @param bytes Raw vector -- the complete `.rds` file.
#'
#' @return Job env, already inserted into `session[["jobs"]]`.
#'
#' @author EDG
#' @keywords internal
#' @noRd
load_model_job <- function(session, bytes) {
  if (!is.raw(bytes) || length(bytes) == 0L) {
    rtemis.core::abort(
      "An `.rds` payload is required.",
      class = "rtemislive_invalid_params"
    )
  }

  tmp <- tempfile(fileext = ".rds")
  on.exit(unlink(tmp), add = TRUE)
  writeBin(bytes, tmp)

  result <- tryCatch(
    readRDS(tmp),
    error = function(e) {
      rtemis.core::abort(
        "Could not read the uploaded file as an .rds object: ",
        conditionMessage(e),
        class = "rtemislive_invalid_params"
      )
    }
  )

  if (
    !inherits(result, "rtemis::Supervised") &&
      !inherits(result, "rtemis::SupervisedRes")
  ) {
    rtemis.core::abort(
      "The uploaded object is not a Supervised model (rtemis::Supervised or rtemis::SupervisedRes).",
      class = "rtemislive_invalid_params"
    )
  }

  # The run record's provenance holds the *original* run's wall-clock bounds
  # (empty when the model carries no session). They give the job the elapsed
  # time of that run; with the time of the upload, every loaded model would
  # read "Done in 0.00s".
  provenance <- rtemis::record(result)[["provenance"]]
  run_started <- parse_record_time(provenance[["started"]])
  run_finished <- parse_record_time(provenance[["finished"]])

  job_id <- new_job_id()
  now <- Sys.time()
  job <- new.env(parent = emptyenv())
  job[["id"]] <- job_id
  job[["session_id"]] <- session[["id"]]
  job[["type"]] <- "train"
  job[["params"]] <- list()
  job[["submitted_at"]] <- run_started %||% now
  job[["started_at"]] <- run_started %||% now
  job[["ended_at"]] <- run_finished %||% now
  job[["abort_requested_at"]] <- NULL
  job[["abort_cause"]] <- NULL
  job[["cause"]] <- NULL
  job[["mirai"]] <- NULL
  job[["result"]] <- result
  job[["error"]] <- NULL
  job[["progress"]] <- list()
  job[["pending_expr"]] <- NULL
  job[["pending_env"]] <- NULL
  job[["status"]] <- "completed"

  session[["jobs"]][[job_id]] <- job
  touch_session(session)
  rtemis.core::info(
    "Job ",
    job_id,
    " loaded from an uploaded .rds (session ",
    session[["id"]],
    ").",
    package = "rtemis.server"
  )
  job
}


#' Promote pending jobs into running when slots are available
#'
#' Walks every session's job env, collects pending jobs across all
#' sessions, sorts by `submitted_at`, and launches as many as
#' `max_concurrent - count_active_jobs()` allows. For each promotion,
#' emits a `job.started` event to the owning session.
#'
#' Called once per tick from `host_tick()`.
#'
#' @param server Server env.
#'
#' @return Integer. Number of jobs promoted this tick.
#'
#' @author EDG
#' @keywords internal
#' @noRd
promote_pending_jobs <- function(server) {
  max_c <- server[["max_concurrent"]] %||% 8L
  free <- max_c - count_active_jobs()
  if (free <= 0L) {
    return(0L)
  }

  reg <- session_registry()
  pending <- list()
  for (sid in ls(reg)) {
    s <- reg[[sid]]
    jobs <- s[["jobs"]]
    for (jid in ls(jobs)) {
      j <- jobs[[jid]]
      if (identical(j[["status"]], "pending")) {
        pending[[length(pending) + 1L]] <- j
      }
    }
  }
  if (length(pending) == 0L) {
    return(0L)
  }

  ts <- vapply(
    pending,
    function(j) as.numeric(j[["submitted_at"]]),
    numeric(1L)
  )
  pending <- pending[order(ts)]

  n_promote <- min(free, length(pending))
  promoted <- 0L
  for (i in seq_len(n_promote)) {
    job <- pending[[i]]
    tryCatch(
      {
        job[["mirai"]] <- launch_job(
          job[["pending_expr"]],
          job[["pending_env"]]
        )
        job[["status"]] <- "running"
        job[["started_at"]] <- Sys.time()
        job[["pending_expr"]] <- NULL
        job[["pending_env"]] <- NULL

        s <- reg[[job[["session_id"]]]]
        if (!is.null(s)) {
          ev <- make_event(
            "job.started",
            data = list(
              job_id = job[["id"]],
              started_at = iso8601(job[["started_at"]])
            )
          )
          emit_event_to_session(server, s, ev)
        }
        rtemis.core::info(
          "Job ",
          job[["id"]],
          " started (",
          job[["type"]] %||% "?",
          ").",
          package = "rtemis.server"
        )
        promoted <- promoted + 1L
      },
      error = function(e) {
        # Promotion failed (mirai serialize error, daemon dead, emit
        # broke). The job is marked as failed, which takes it out of the queue.
        # poll_active_jobs will pick up the terminal status next tick
        # and emit job.failed.
        rtemis.core::warn(
          "Promotion failed for job ",
          job[["id"]],
          ": ",
          conditionMessage(e),
          package = "rtemis.server"
        )
        job[["status"]] <- "failed"
        job[["ended_at"]] <- Sys.time()
        job[["pending_expr"]] <- NULL
        job[["pending_env"]] <- NULL
        job[["error"]] <- list(
          code = "internal_error",
          message = paste0(
            "Failed to start pending job: ",
            conditionMessage(e)
          )
        )
      }
    )
  }
  promoted
}


#' Queue position (1-based) of a pending job
#'
#' Counts pending jobs across all sessions with an earlier
#' `submitted_at`, plus one. Returns `NULL` for a job that is not pending.
#'
#' @param job Job env.
#'
#' @return Integer scalar or `NULL`.
#'
#' @author EDG
#' @keywords internal
#' @noRd
job_queue_position <- function(job) {
  if (!identical(job[["status"]], "pending")) {
    return(NULL)
  }
  my_ts <- as.numeric(job[["submitted_at"]])
  ahead <- 0L
  reg <- session_registry()
  for (sid in ls(reg)) {
    jobs <- reg[[sid]][["jobs"]]
    for (jid in ls(jobs)) {
      j <- jobs[[jid]]
      if (
        identical(j[["status"]], "pending") &&
          as.numeric(j[["submitted_at"]]) < my_ts
      ) {
        ahead <- ahead + 1L
      }
    }
  }
  ahead + 1L
}


#' Count running jobs across all sessions
#'
#' @return Integer.
#'
#' @author EDG
#' @keywords internal
#' @noRd
count_active_jobs <- function() {
  reg <- session_registry()
  total <- 0L
  for (sid in ls(reg)) {
    jobs <- reg[[sid]][["jobs"]]
    for (jid in ls(jobs)) {
      if (identical(jobs[[jid]][["status"]], "running")) {
        total <- total + 1L
      }
    }
  }
  total
}


#' Count a session's pending and running jobs
#'
#' @param session Session env.
#'
#' @return Integer.
#'
#' @author EDG
#' @keywords internal
#' @noRd
count_unfinished_jobs <- function(session) {
  jobs <- session[["jobs"]]
  statuses <- vapply(
    ls(jobs),
    function(jid) jobs[[jid]][["status"]],
    character(1L)
  )
  sum(statuses %in% c("pending", "running"))
}


#' Stop a session's unfinished jobs
#'
#' Used before the session is removed, when no later tick will finalize them.
#'
#' @param session Session env.
#' @param cause Character \{"request", "shutdown"\}: What ends the jobs.
#'
#' @return `NULL`, invisibly.
#'
#' @author EDG
#' @keywords internal
#' @noRd
stop_session_jobs <- function(session, cause = "request") {
  jobs <- session[["jobs"]]
  for (jid in ls(jobs)) {
    if (jobs[[jid]][["status"]] %in% c("pending", "running")) {
      abort_job(session, jid, cause = cause)
    }
  }
  invisible(NULL)
}


# %% Resolution and finalization --------------------------------------------

#' Non-blocking check for job resolution
#'
#' Returns `TRUE` if the mirai has resolved and the job was finalized
#' (status moved to `completed` / `failed` / `aborted`). Returns
#' `FALSE` if the mirai is still running.
#'
#' This is the polling primitive the host event loop calls each tick on
#' every active job.
#'
#' @param job Job env.
#'
#' @return Logical scalar.
#'
#' @author EDG
#' @keywords internal
#' @noRd
check_job_resolved <- function(job) {
  if (job[["status"]] %in% JOB_ENDED) {
    return(TRUE) # already finalized
  }
  if (identical(job[["status"]], "pending")) {
    return(FALSE) # not started yet; no mirai handle to poll
  }
  if (mirai::unresolved(job[["mirai"]])) {
    return(FALSE)
  }
  finalize_job(job)
  TRUE
}


#' Finalize a resolved job
#'
#' Reads the mirai's value (non-blocking - only call after `unresolved()`
#' returns `FALSE`), sets timing, and transitions status.
#'
#' Status transitions:
#'
#' - mirai produced a value -> `completed`, whether or not an abort was
#'   requested: the job ran to its end before the abort took effect.
#' - mirai produced an `errorValue` after an abort request -> `aborted`, with
#'   the request's cause.
#' - mirai produced a `miraiInterrupt` -> `aborted`, with cause `interrupt`.
#' - mirai produced any other error -> `failed`, with `error`.
#'
#' @param job Job env.
#'
#' @return The job, invisibly.
#'
#' @author EDG
#' @keywords internal
#' @noRd
finalize_job <- function(job) {
  m <- job[["mirai"]]
  value <- m$data
  is_err <- inherits(value, "errorValue") || inherits(value, "miraiError")

  job[["ended_at"]] <- Sys.time()

  if (!is_err) {
    job[["status"]] <- "completed"
    job[["result"]] <- value
  } else if (!is.null(job[["abort_requested_at"]])) {
    job[["status"]] <- "aborted"
    job[["cause"]] <- job[["abort_cause"]]
  } else if (inherits(value, "miraiInterrupt")) {
    job[["status"]] <- "aborted"
    job[["cause"]] <- "interrupt"
  } else {
    job[["status"]] <- "failed"
    job[["error"]] <- list(
      code = "internal_error",
      message = format_mirai_error(value)
    )
  }

  dur <- if (!is.null(job[["started_at"]])) {
    sprintf(
      " in %.2fs",
      as.numeric(
        difftime(job[["ended_at"]], job[["started_at"]], units = "secs")
      )
    )
  } else {
    ""
  }
  if (identical(job[["status"]], "failed")) {
    rtemis.core::warn(
      "Job ",
      job[["id"]],
      " failed",
      dur,
      ": ",
      job[["error"]][["message"]],
      package = "rtemis.server"
    )
  } else {
    rtemis.core::info(
      "Job ",
      job[["id"]],
      " ",
      job[["status"]],
      dur,
      if (identical(job[["status"]], "aborted")) {
        paste0(" (", job[["cause"]], ")")
      },
      ".",
      package = "rtemis.server"
    )
  }

  invisible(job)
}


#' Format a mirai error value into a short string
#'
#' An `errorValue` without a message is an NNG error code. Code 19, "Connection
#' reset", is what a task returns when its daemon dies.
#'
#' @param value `errorValue` or `miraiError`: Value of a failed task.
#'
#' @return Character scalar.
#'
#' @author EDG
#' @keywords internal
#' @noRd
format_mirai_error <- function(value) {
  .msg <- attr(value, "message", exact = TRUE)
  if (is.null(.msg)) {
    if (is.integer(value) && length(value) == 1L) {
      code <- as.integer(unclass(value))
      if (code == 19L) {
        return(paste0(
          "The worker process ended before the job finished. ",
          "Running out of memory is a common cause."
        ))
      }
      return(paste("Worker error", nanonext::nng_error(code)))
    }
    .msg <- tryCatch(as.character(value), error = function(e) "Unknown error.")
  }
  if (length(.msg) > 1L) {
    .msg <- paste(.msg, collapse = " ")
  }
  .msg
}


# %% Abort ------------------------------------------------------------------

#' Statuses of a job that has ended
#' @keywords internal
#' @noRd
JOB_ENDED <- c("completed", "failed", "aborted")


#' Abort a job
#'
#' A pending job never reached a daemon and ends at once as `aborted`. A
#' running job keeps the status `running`, records `abort_requested_at`, and
#' mirai is asked to stop the task; `finalize_job()` sets the end status once
#' the daemon returns. Compiled code does not check for R interrupts; see spec
#' paragraph 6.6. A job that has ended is left as it is.
#'
#' @param session Session env.
#' @param job_id Character scalar.
#' @param cause Character \{"request", "shutdown"\}: What ends the job.
#'
#' @return The job env.
#'
#' @author EDG
#' @keywords internal
#' @noRd
abort_job <- function(session, job_id, cause = "request") {
  job <- session[["jobs"]][[job_id]]
  if (is.null(job)) {
    rtemis.core::abort(
      "Unknown job_id '",
      job_id,
      "'.",
      class = "rtemislive_not_found"
    )
  }
  if (job[["status"]] %in% JOB_ENDED || !is.null(job[["abort_requested_at"]])) {
    return(job)
  }
  if (identical(job[["status"]], "pending")) {
    # The `emitted_resolution` flag stays unset, so `poll_active_jobs()` emits
    # `job.aborted` on the next tick.
    job[["status"]] <- "aborted"
    job[["cause"]] <- cause
    job[["ended_at"]] <- Sys.time()
    job[["pending_expr"]] <- NULL
    job[["pending_env"]] <- NULL
    touch_session(session)
    rtemis.core::info(
      "Job ",
      job_id,
      " aborted before start (",
      cause,
      ").",
      package = "rtemis.server"
    )
    return(job)
  }
  job[["abort_requested_at"]] <- Sys.time()
  job[["abort_cause"]] <- cause
  tryCatch(
    mirai::stop_mirai(job[["mirai"]]),
    error = function(e) {
      # The task may resolve between the check and the call. The next tick
      # polls the resolution.
      NULL
    }
  )
  touch_session(session)
  rtemis.core::info(
    "Job ",
    job_id,
    " abort requested (",
    cause,
    ").",
    package = "rtemis.server"
  )
  job
}


# %% Lookup, list, delete ----------------------------------------------------

#' Get a job by id
#'
#' @param session Session env.
#' @param job_id Character scalar.
#'
#' @return Job env, or `NULL`.
#'
#' @author EDG
#' @keywords internal
#' @noRd
get_job <- function(session, job_id) {
  jobs <- session[["jobs"]]
  if (
    !is.character(job_id) ||
      length(job_id) != 1L ||
      !exists(job_id, envir = jobs, inherits = FALSE)
  ) {
    return(NULL)
  }
  jobs[[job_id]]
}


#' Summarize a single job (wire-shaped)
#'
#' @param job Job env.
#'
#' @return Named list.
#'
#' @author EDG
#' @keywords internal
#' @noRd
job_summary <- function(job) {
  prog <- job[["progress"]]
  out <- list(
    job_id = job[["id"]],
    type = job[["type"]],
    status = job[["status"]],
    submitted_at = iso8601(job[["submitted_at"]]),
    started_at = if (is.null(job[["started_at"]])) {
      NULL
    } else {
      iso8601(job[["started_at"]])
    },
    ended_at = if (is.null(job[["ended_at"]])) {
      NULL
    } else {
      iso8601(job[["ended_at"]])
    },
    abort_requested_at = if (is.null(job[["abort_requested_at"]])) {
      NULL
    } else {
      iso8601(job[["abort_requested_at"]])
    },
    cause = job[["cause"]],
    stage = prog[["stage"]],
    fraction = prog[["fraction"]],
    last_message = prog[["message"]],
    error = job[["error"]]
  )
  if (identical(job[["status"]], "pending")) {
    out[["queue_position"]] <- job_queue_position(job)
  }
  out
}


#' List jobs in a session (wire-shaped)
#'
#' @param session Session env.
#'
#' @return List of named lists.
#'
#' @author EDG
#' @keywords internal
#' @noRd
list_jobs <- function(session) {
  jobs <- session[["jobs"]]
  lapply(ls(jobs), function(jid) job_summary(jobs[[jid]]))
}


#' Delete a finished job
#'
#' Refuses a pending or running job: a client aborts it and waits for its
#' end first.
#'
#' @param session Session env.
#' @param job_id Character scalar.
#'
#' @return Logical scalar.
#'
#' @author EDG
#' @keywords internal
#' @noRd
delete_job <- function(session, job_id) {
  jobs <- session[["jobs"]]
  if (
    !is.character(job_id) ||
      length(job_id) != 1L ||
      !exists(job_id, envir = jobs, inherits = FALSE)
  ) {
    return(FALSE)
  }
  job <- jobs[[job_id]]
  if (!job[["status"]] %in% JOB_ENDED) {
    rtemis.core::abort(
      "Cannot delete a ",
      job[["status"]],
      " job - abort it and wait for its end first.",
      class = "rtemislive_invalid_params"
    )
  }
  rm(list = job_id, envir = jobs)
  touch_session(session)
  TRUE
}


# %% Progress integration ----------------------------------------------------

#' Update a job's progress snapshot
#'
#' Called by the host event loop when it routes a `job.progress` event
#' arriving on the progress pull socket. Stores the latest stage /
#' fraction / message on the job so `job.list` / `job.status` can return
#' them.
#'
#' @param job Job env.
#' @param progress Named list with optional `stage`, `fraction`,
#'   `message`, `metrics`.
#'
#' @return The job, invisibly.
#'
#' @author EDG
#' @keywords internal
#' @noRd
record_job_progress <- function(job, progress) {
  if (!is.list(progress)) {
    rtemis.core::abort("`progress` must be a list.")
  }
  cur <- job[["progress"]]
  for (k in names(progress)) {
    cur[[k]] <- progress[[k]]
  }
  job[["progress"]] <- cur
  invisible(job)
}


#' Parse a run record timestamp
#'
#' Run records write times as ISO 8601 UTC strings with milliseconds, and an
#' empty string when the run recorded none.
#'
#' @param x Optional character scalar: Timestamp.
#'
#' @return POSIXct, or NULL for an empty or absent timestamp.
#'
#' @author EDG
#' @keywords internal
#' @noRd
parse_record_time <- function(x) {
  if (is.null(x) || !nzchar(x)) {
    return(NULL)
  }
  as.POSIXct(x, format = "%Y-%m-%dT%H:%M:%OSZ", tz = "UTC")
}
