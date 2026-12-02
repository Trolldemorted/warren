use chrono::{DateTime, TimeZone, Utc};
use forgejo_api::structs::{Issue, IssueListIssuesQuery, IssueListIssuesQueryState, StateType};
use forgejo_api::{Auth, Forgejo};
use std::borrow::Cow;
use std::time::Duration;
use url::Url;
use uuid::Uuid;

use crate::db::Db;
use crate::error::{AppError, AppResult};
use crate::models::ActionItem;

/// Upper bound for one per-config round of Forgejo calls. A hung host would
/// otherwise stall the whole page (or the scheduler gate) indefinitely.
const FORGEJO_TIMEOUT: Duration = Duration::from_secs(10);

/// Run one per-config fetch under [`FORGEJO_TIMEOUT`]; an elapsed timeout becomes
/// the same `BadGateway` error a failed request produces, so callers report it
/// as that config's error.
async fn with_timeout<T>(fut: impl std::future::Future<Output = AppResult<T>>) -> AppResult<T> {
    match tokio::time::timeout(FORGEJO_TIMEOUT, fut).await {
        Ok(r) => r,
        Err(_) => Err(AppError::BadGateway(format!(
            "forgejo request timed out after {}s",
            FORGEJO_TIMEOUT.as_secs()
        ))),
    }
}

fn client(base_url: &str, access_token: &str) -> AppResult<Forgejo> {
    let url = Url::parse(base_url)
        .map_err(|e| AppError::BadRequest(format!("invalid forgejo base_url: {e}")))?;
    Forgejo::with_user_agent(
        Auth::Token(access_token),
        url,
        concat!("warren/", env!("CARGO_PKG_VERSION")),
    )
    .map_err(|e| AppError::BadRequest(format!("forgejo client: {e}")))
}

/// Build the exact URL forgejo-api will GET for `issue_list_issues`.
/// Mirrors the path layout in `forgejo-api`'s generated endpoint
/// (`/api/v1/repos/{owner}/{repo}/issues`) and percent-encodes owner
/// / repo the same way `urlencoding::encode` does. The query is
/// passed verbatim so callers can attach their own params without
/// double-encoding — pass `""` for no query string.
fn issue_list_url(base_url: &str, owner: &str, repo: &str, query: &str) -> AppResult<String> {
    let mut url = Url::parse(base_url)
        .map_err(|e| AppError::BadRequest(format!("invalid forgejo base_url: {e}")))?;
    {
        let mut segs = url.path_segments_mut().map_err(|_| {
            AppError::BadRequest(format!("forgejo base_url has no path: {base_url}"))
        })?;
        segs.pop_if_empty();
        segs.push("api");
        segs.push("v1");
        segs.push("repos");
        segs.push(owner);
        segs.push(repo);
        segs.push("issues");
    }
    if !query.is_empty() {
        url.set_query(Some(query));
    }
    Ok(url.to_string())
}

/// Build the exact URL forgejo-api will GET for
/// `issue_list_issue_dependencies`. Same path layout as
/// `issue_list_url`, plus `/issues/{index}/dependencies`.
fn issue_deps_url(base_url: &str, owner: &str, repo: &str, index: i64) -> AppResult<String> {
    let mut url = Url::parse(base_url)
        .map_err(|e| AppError::BadRequest(format!("invalid forgejo base_url: {e}")))?;
    {
        let mut segs = url.path_segments_mut().map_err(|_| {
            AppError::BadRequest(format!("forgejo base_url has no path: {base_url}"))
        })?;
        segs.pop_if_empty();
        segs.push("api");
        segs.push("v1");
        segs.push("repos");
        segs.push(owner);
        segs.push(repo);
        segs.push("issues");
        segs.push(&index.to_string());
        segs.push("dependencies");
    }
    Ok(url.to_string())
}

fn deps_have_open(deps: &[Issue]) -> bool {
    deps.iter()
        .any(|d| matches!(d.state, Some(StateType::Open)))
}

/// Only `http`/`https` URLs are safe to put in an `href`.
fn is_web_url(s: &str) -> bool {
    Url::parse(s)
        .map(|u| matches!(u.scheme(), "http" | "https"))
        .unwrap_or(false)
}

fn issue_to_item(config_id: Uuid, host: &str, owner: &str, repo: &str, issue: Issue) -> ActionItem {
    ActionItem {
        config_id,
        host: host.to_string(),
        owner: owner.to_string(),
        repo: repo.to_string(),
        number: issue.number.unwrap_or(0),
        title: issue.title.unwrap_or_default(),
        // Rendered as an `href` on the agents page. HTML escaping does not
        // stop a `javascript:` (or `data:`) URL from a malicious Forgejo
        // host, so only web links survive; anything else renders as an
        // empty href.
        html_url: issue
            .html_url
            .as_ref()
            .map(|u| u.as_str().to_string())
            .filter(|s| is_web_url(s))
            .unwrap_or_default(),
        updated_at: issue.updated_at.and_then(|t| {
            let nanos = t.nanosecond();
            Utc.timestamp_opt(t.unix_timestamp(), nanos).single()
        }),
    }
}

/// Fetch one (host, owner, repo) triple's open items assigned to the
/// given forgejo user, skipping any whose dependency list still has an
/// open blocker. Returns `(issues, prs)`. Per-config errors propagate —
/// callers iterate configs and decide whether to swallow them (the
/// public surface below does).
pub async fn fetch_unblocked_assigned(
    config_id: Uuid,
    host: &str,
    base_url: &str,
    owner: &str,
    repo: &str,
    access_token: &str,
    forgejo_username: &str,
) -> AppResult<(Vec<ActionItem>, Vec<ActionItem>)> {
    let api = client(base_url, access_token)?;
    let issues_url = issue_list_url(
        base_url,
        owner,
        repo,
        &format!("state=open&assigned_by={forgejo_username}"),
    )?;
    let issues = api
        .issue_list_issues(
            owner,
            repo,
            IssueListIssuesQuery {
                state: Some(IssueListIssuesQueryState::Open),
                assigned_by: Some(forgejo_username.to_string()),
                ..Default::default()
            },
        )
        .all()
        .await
        .map_err(|e| AppError::from(e).with_url(&issues_url))?;

    let mut issue_items = Vec::new();
    let mut pr_items = Vec::new();
    for issue in issues {
        let number = match issue.number {
            Some(n) => n,
            None => continue,
        };
        let deps_url = issue_deps_url(base_url, owner, repo, number)?;
        let deps = match api
            .issue_list_issue_dependencies(owner, repo, number)
            .send()
            .await
            .map_err(|e| AppError::from(e).with_url(&deps_url))
        {
            Ok(d) => d,
            Err(e) => {
                log::warn!(
                    "forgejo: cfg {} GET {} failed ({e}); treating as unblocked",
                    config_id,
                    deps_url
                );
                Vec::new()
            }
        };
        if deps_have_open(&deps) {
            continue;
        }
        let is_pr = issue.pull_request.is_some();
        let item = issue_to_item(config_id, host, owner, repo, issue);
        if is_pr {
            pr_items.push(item);
        } else {
            issue_items.push(item);
        }
    }
    Ok((issue_items, pr_items))
}

/// Per-config fetch with the same dependency-skip semantics as
/// `fetch_unblocked_assigned`. Used by the shared aggregation helpers
/// below and intentionally free-standing so its caller can pick
/// what to do with an error (log it vs. fail the response).
async fn fetch_unblocked_assigned_for_config(
    config: &crate::entity::agent_forgejo_config::Model,
) -> AppResult<(Vec<ActionItem>, Vec<ActionItem>)> {
    fetch_unblocked_assigned(
        config.id,
        &config.base_url,
        &config.base_url,
        &config.owner,
        &config.repo,
        &config.access_token,
        &config.forgejo_username,
    )
    .await
}

/// Fetch one (host, owner, repo) triple's open, *unassigned* items
/// that carry any of the given labels (OR semantics), skipping any
/// whose dependency list still has an open blocker. Empty `labels`
/// short-circuits with `(vec![], vec![])` — sending `labels=""` to
/// forgejo is undefined and would otherwise pull the whole open
/// issue list at scale.
///
/// The forgejo-api `IssueListIssuesQuery` has no `assignee` field,
/// so the "unassigned" filter has to happen client-side. An item is
/// considered assigned if `issue.assignee.is_some()` or
/// `issue.assignees` is non-empty. Same dependency-skip semantics as
/// `fetch_unblocked_assigned`.
pub async fn fetch_unblocked_unassigned_with_label(
    config_id: Uuid,
    host: &str,
    base_url: &str,
    owner: &str,
    repo: &str,
    access_token: &str,
    labels: &[String],
) -> AppResult<(Vec<ActionItem>, Vec<ActionItem>)> {
    if labels.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let api = client(base_url, access_token)?;
    let labels_csv = labels.join(",");
    let issues_url = issue_list_url(
        base_url,
        owner,
        repo,
        &format!("state=open&labels={labels_csv}"),
    )?;
    let issues = api
        .issue_list_issues(
            owner,
            repo,
            IssueListIssuesQuery {
                state: Some(IssueListIssuesQueryState::Open),
                labels: Some(labels_csv),
                ..Default::default()
            },
        )
        .all()
        .await
        .map_err(|e| AppError::from(e).with_url(&issues_url))?;

    // Per-stage accounting. Each drop below is silent by default, so a
    // count that looks wrong on the agents page gives no way to tell which
    // filter took the issues. The summary line at the end is the one to
    // grep when a count looks wrong.
    let fetched = issues.len();
    let mut dropped_assigned: Vec<i64> = Vec::new();
    let mut dropped_blocked: Vec<i64> = Vec::new();
    let mut kept: Vec<i64> = Vec::new();

    let mut issue_items = Vec::new();
    let mut pr_items = Vec::new();
    for issue in issues {
        if issue.assignee.is_some()
            || issue
                .assignees
                .as_ref()
                .map(|v| !v.is_empty())
                .unwrap_or(false)
        {
            if let Some(n) = issue.number {
                dropped_assigned.push(n);
            }
            continue;
        }
        let number = match issue.number {
            Some(n) => n,
            None => continue,
        };
        let deps_url = issue_deps_url(base_url, owner, repo, number)?;
        let deps = match api
            .issue_list_issue_dependencies(owner, repo, number)
            .send()
            .await
            .map_err(|e| AppError::from(e).with_url(&deps_url))
        {
            Ok(d) => d,
            Err(e) => {
                log::warn!(
                    "forgejo: cfg {} GET {} failed ({e}); treating as unblocked",
                    config_id,
                    deps_url
                );
                Vec::new()
            }
        };
        if deps_have_open(&deps) {
            // Name the blockers. "it has dependencies" is not a diagnosis,
            // especially when the blocker is stale or self-referential and
            // will never close.
            let blockers: Vec<String> = deps
                .iter()
                .filter(|d| matches!(d.state, Some(StateType::Open)))
                .map(|d| {
                    format!(
                        "#{} ({})",
                        d.number.unwrap_or(0),
                        d.title.clone().unwrap_or_default()
                    )
                })
                .collect();
            log::debug!(
                "forgejo: cfg {} issue #{number} dropped: open blocker(s) {}",
                config_id,
                blockers.join(", ")
            );
            dropped_blocked.push(number);
            continue;
        }
        kept.push(number);
        let is_pr = issue.pull_request.is_some();
        let item = issue_to_item(config_id, host, owner, repo, issue);
        if is_pr {
            pr_items.push(item);
        } else {
            issue_items.push(item);
        }
    }
    log::debug!(
        "forgejo: cfg {config_id} unclaimed {owner}/{repo} labels={:?} fetched={fetched} \
         kept={} dropped_assigned={} dropped_blocked={} -> issues={} prs={}",
        labels,
        kept.len(),
        dropped_assigned.len(),
        dropped_blocked.len(),
        issue_items.len(),
        pr_items.len()
    );
    log::debug!(
        "forgejo: cfg {config_id} kept issue numbers: {:?}",
        kept.iter().take(25).collect::<Vec<_>>()
    );
    // Surfaced at warn so it shows without `RUST_LOG=debug`: Forgejo matched
    // issues for this label and every one of them was filtered out. That is
    // the "the label is right but the count is zero" case, and at info level
    // it used to be completely invisible.
    if fetched > 0 && issue_items.is_empty() && pr_items.is_empty() {
        log::warn!(
            "forgejo: cfg {config_id} {owner}/{repo} labels={:?} matched {fetched} open \
             issue(s) but kept none (assigned={}, blocked_by_open_dep={}) — \
             the label matches, a filter is dropping them",
            labels,
            dropped_assigned.len(),
            dropped_blocked.len()
        );
    }
    Ok((issue_items, pr_items))
}

/// Per-config wrapper around `fetch_unblocked_unassigned_with_label`.
async fn fetch_unblocked_unassigned_for_config(
    config: &crate::entity::agent_forgejo_config::Model,
    labels: &[String],
) -> AppResult<(Vec<ActionItem>, Vec<ActionItem>)> {
    fetch_unblocked_unassigned_with_label(
        config.id,
        &config.base_url,
        &config.base_url,
        &config.owner,
        &config.repo,
        &config.access_token,
        labels,
    )
    .await
}

/// Resolve the forgejo label list to use for "what could this agent's
/// team claim" lookups. Fallback chain:
///   1. `override_labels` — the caller's own per-scope override
///      (e.g. `scheduled_prompts.additional_labels`, when a schedule
///      has its own label list set by the operator).
///   2. `agent_claimable_labels` — the per-agent override on
///      `agents.claimable_labels` (set via the agent edit form).
///   3. `[agent_class]` — the historical default; preserves today's
///      "single team per `class`" semantics for any agent that hasn't
///      been migrated.
///
/// Returns the labels to pass to `unclaimed_work_items_for_agent`.
/// Used by both the agents-page Claimable column and the scheduler's
/// pre-fire gate so the dashboard and the scheduler agree on the same
/// pool of items. Documented in `entity::agent::Model::claimable_labels`.
pub fn resolve_claimable_labels<'a>(
    override_labels: &'a [String],
    agent_claimable_labels: &'a [String],
    agent_class: &'a str,
) -> Cow<'a, [String]> {
    if !override_labels.is_empty() {
        Cow::Borrowed(override_labels)
    } else if !agent_claimable_labels.is_empty() {
        Cow::Borrowed(agent_claimable_labels)
    } else if agent_class.is_empty() {
        Cow::Borrowed(&[])
    } else {
        // No agent-class to materialize into a `String`; the only
        // call sites that pass an empty class are the scheduler's
        // deleted-agent fallback, which today would also have hit the
        // empty-label guard. Borrow a synthetic single-element slice
        // by allocating once here — happens at most once per fire
        // tick, not in a hot loop.
        Cow::Owned(vec![agent_class.to_string()])
    }
}

/// Two-pole aggregator pair — replaced the old
/// `unblocked_work_items_for_agent` + `count_work_items_for_agent`
/// pair, which merged assigned and unassigned-by-label into a single
/// response. Callers that needed the two pools separately (the agents
/// page's assigned column vs. Claimable column) had to either fetch
/// twice or split the merged response downstream — both ugly. These
/// two helpers each return a single pool, sorted by `updated_at`
/// desc, and share the per-config error-swallowing contract so a
/// single broken forgejo config doesn't blank the response.
///
/// Callers that need a count of both pools (e.g. the scheduler's
/// pre-fire gate) call both helpers and sum the `.len()`s — one extra
/// `Vec::len()` per call, no extra HTTP round-trips vs. today because
/// both pools were already fetched into separate vectors internally.
pub async fn assigned_work_items_for_agent(
    db: &Db,
    agent_id: Uuid,
) -> AppResult<((Vec<ActionItem>, Vec<ActionItem>), Vec<String>)> {
    let configs = crate::db_ops::list_forgejo_configs_for_agent(db, agent_id).await?;
    let mut issues = Vec::new();
    let mut pull_requests = Vec::new();
    let mut errors = Vec::new();
    for cfg in &configs {
        if cfg.forgejo_username.trim().is_empty() {
            log::warn!(
                "forgejo: cfg {} ({}@{}/{}) skipped: forgejo_username is empty",
                cfg.id,
                cfg.base_url,
                cfg.owner,
                cfg.repo
            );
            continue;
        }
        match with_timeout(fetch_unblocked_assigned_for_config(cfg)).await {
            Ok((mut iss, mut prs)) => {
                issues.append(&mut iss);
                pull_requests.append(&mut prs);
            }
            Err(e) => {
                log::error!(
                    "forgejo: cfg {} ({}@{}/{}) assigned fetch failed: {e}",
                    cfg.id,
                    cfg.forgejo_username,
                    cfg.owner,
                    cfg.repo
                );
                log::debug!("forgejo: cfg {} detail: {e:?}", cfg.id);
                errors.push(format!(
                    "{}/{}: {}",
                    cfg.owner,
                    cfg.repo,
                    truncate(&e.to_string(), PER_CONFIG_ERROR_MAX)
                ));
            }
        }
    }
    issues.sort_by_key(|b| std::cmp::Reverse(b.updated_at));
    pull_requests.sort_by_key(|b| std::cmp::Reverse(b.updated_at));
    Ok(((issues, pull_requests), errors))
}

/// Companion to `assigned_work_items_for_agent`: fetches only the
/// unassigned-by-label items across every forgejo config row belonging
/// to `agent_id`, filtered to items whose labels match any element of
/// `additional_labels` (OR semantics — mirrors the scheduler gate).
///
/// `additional_labels` is required (the function will return no items
/// when it's empty — callers that want a label-less "all unassigned"
/// view should pass a sentinel like `&["*".into()]`). Per-config
/// errors are swallowed into the `errors` Vec (same semantics as
/// `assigned_work_items_for_agent`) so a single broken forgejo config
/// doesn't blank the whole column.
pub async fn unclaimed_work_items_for_agent(
    db: &Db,
    agent_id: Uuid,
    additional_labels: &[String],
) -> AppResult<((Vec<ActionItem>, Vec<ActionItem>), Vec<String>)> {
    if additional_labels.is_empty() {
        // the agents page always passes a label list
        // (the agent's `class`), so empty here would mean a caller
        // misuse. Return zero items + no errors so the UI shows a
        // clean "0" badge rather than masking the bug behind a fetch
        // that hits every config and returns nothing meaningful.
        log::warn!(
            "forgejo: unclaimed_work_items_for_agent called with empty additional_labels for agent {agent_id}; returning empty"
        );
        return Ok(((Vec::new(), Vec::new()), Vec::new()));
    }
    let configs = crate::db_ops::list_forgejo_configs_for_agent(db, agent_id).await?;
    // Log what we are actually asking Forgejo for. A label the operator set
    // on the agent that never reaches this line is indistinguishable from a
    // label Forgejo does not match — they look identical on the page.
    log::debug!(
        "forgejo: agent {agent_id} unclaimed: {} config(s), labels={:?}",
        configs.len(),
        additional_labels
    );
    let mut issues = Vec::new();
    let mut pull_requests = Vec::new();
    let mut errors = Vec::new();
    for cfg in &configs {
        if cfg.forgejo_username.trim().is_empty() {
            log::warn!(
                "forgejo: cfg {} ({}@{}/{}) skipped: forgejo_username is empty",
                cfg.id,
                cfg.base_url,
                cfg.owner,
                cfg.repo
            );
            continue;
        }
        match with_timeout(fetch_unblocked_unassigned_for_config(
            cfg,
            additional_labels,
        ))
        .await
        {
            Ok((mut iss, mut prs)) => {
                issues.append(&mut iss);
                pull_requests.append(&mut prs);
            }
            Err(e) => {
                log::error!(
                    "forgejo: cfg {} ({}@{}/{}) unclaimed fetch failed: {e}",
                    cfg.id,
                    cfg.forgejo_username,
                    cfg.owner,
                    cfg.repo
                );
                log::debug!("forgejo: cfg {} detail: {e:?}", cfg.id);
                errors.push(format!(
                    "{}/{}: {}",
                    cfg.owner,
                    cfg.repo,
                    truncate(&e.to_string(), PER_CONFIG_ERROR_MAX)
                ));
            }
        }
    }
    issues.sort_by_key(|b| std::cmp::Reverse(b.updated_at));
    pull_requests.sort_by_key(|b| std::cmp::Reverse(b.updated_at));
    log::debug!(
        "forgejo: agent {agent_id} unclaimed total: issues={} prs={} errors={}",
        issues.len(),
        pull_requests.len(),
        errors.len()
    );
    Ok(((issues, pull_requests), errors))
}

#[allow(dead_code)]
fn _ensure_date_time_type_used(_: DateTime<Utc>) {}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_string();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + 1);
    out.push_str(&s[..end]);
    out.push('…');
    out
}

/// Cap for the per-config error string that surfaces in the
/// agents-page dashboard. Sized so the full forgejo URL (`GET
/// {base}/api/v1/repos/{owner}/{repo}/issues?…`) plus a short inner
/// error survives in the badge `title` attribute.
const PER_CONFIG_ERROR_MAX: usize = 240;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_web_urls_are_allowed_in_href() {
        assert!(is_web_url("https://forgejo.example/o/r/issues/1"));
        assert!(is_web_url("http://forgejo.example/o/r/pulls/2"));
        assert!(!is_web_url("javascript:alert(1)"));
        assert!(!is_web_url("JavaScript:alert(1)"));
        assert!(!is_web_url("data:text/html,<script>alert(1)</script>"));
        assert!(!is_web_url(""));
        assert!(!is_web_url("/relative/path"));
    }

    #[test]
    fn issue_list_url_strips_trailing_slash_and_appends_path() {
        let url = issue_list_url(
            "https://git.stronk.pw/",
            "Patrician3",
            "Patrizia3",
            "state=open&assigned_by=p3-claude-rewrite-miniax",
        )
        .expect("URL must build");
        assert_eq!(
            url,
            "https://git.stronk.pw/api/v1/repos/Patrician3/Patrizia3/issues?state=open&assigned_by=p3-claude-rewrite-miniax"
        );
    }

    #[test]
    fn issue_list_url_percent_encodes_owner_and_repo() {
        let url = issue_list_url("https://forge.example/", "foo bar", "baz/qux", "")
            .expect("URL must build");
        assert_eq!(
            url,
            "https://forge.example/api/v1/repos/foo%20bar/baz%2Fqux/issues"
        );
    }

    #[test]
    fn issue_deps_url_appends_issue_index_and_segment() {
        let url =
            issue_deps_url("https://git.example", "owner", "repo", 116).expect("URL must build");
        assert_eq!(
            url,
            "https://git.example/api/v1/repos/owner/repo/issues/116/dependencies"
        );
    }

    // per-schedule override beats per-agent
    /// override beats `[class]`. Pinned so a future refactor that
    /// changes the precedence is caught at the unit-test level rather
    /// than as a dashboard/scheduler disagreement.
    #[test]
    fn resolve_claimable_labels_precedence() {
        let sched = vec!["sched-label".to_string()];
        let agent = vec!["agent-label".to_string()];
        let class = "default-class";

        // 1. schedule override wins even when the agent row has its
        //    own labels and the class differs.
        assert_eq!(
            resolve_claimable_labels(&sched, &agent, class).as_ref(),
            &sched[..],
        );
        // 2. schedule empty → fall back to agent override.
        assert_eq!(
            resolve_claimable_labels(&[], &agent, class).as_ref(),
            &agent[..],
        );
        // 3. both empty → fall back to single-element class slice.
        assert_eq!(
            resolve_claimable_labels(&[], &[], class).as_ref(),
            &[class.to_string()][..],
        );
        // 4. scheduler's "agent row gone" fallback (empty class) →
        //    empty slice, so the unclaimed call returns no items and
        //    matches today's pre-fire behavior.
        let empty: &[String] = &[];
        assert_eq!(resolve_claimable_labels(&[], &[], "").as_ref(), empty,);
    }
}
