//! The gates a route runs, in its order, and the words each refuses in.
//!
//! `api_gate` lets `PUBLIC_API_PATHS` through without asking who is there —
//! judged on `request.url.path`, not the routed path — then needs a session
//! (401) and keeps `sales_type=internal` for admins (403). `require_user`
//! needs a session; `require_admin` an admin role or a hardcoded admin;
//! `require_permission` and `require_any_permission` the action on the
//! feature after the tab override, a hardcoded admin passing all of them.
//! The session is resolved once, by the first gate that asks, as
//! `get_current_user` caches it on the request; and the first dependency
//! that is not a gate ends the gates — what follows is the endpoint's.
//!
//! A role matrix that did not answer its statement is the code's own, as
//! `get_permissions_for_role_async` falls back to it; one this service could
//! not ask for is a 503, never a guess at what the person may see.

use std::collections::BTreeSet;

use super::contract::{ApiRoute, Contract, Dependency, Gate};
use super::paths::url_path;
use super::permissions::{self, Matrix};
use super::session::{Caller, Resolver, Unresolved};
use super::signer::SessionKey;
use super::store::AccessStore;
use crate::outage::Reason;
use crate::pyrt::py_lower_strip;

#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    /// 401 `{"detail":"Authentication required"}`.
    Unauthenticated,
    /// 403 with Python's detail.
    Forbidden(String),
    /// Who is asking, or what they may see, could not be told.
    Unresolved(Unresolved),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Every gate passed: the request reaches the endpoint's own work.
    Reached,
    Refused(Refusal),
}

/// What the gates read of a request.
pub struct Ask<'a> {
    /// The path as uvicorn decoded it.
    pub path: &'a str,
    /// The raw query string.
    pub query: &'a str,
    /// The `dashboard_session` cookie, as Starlette parsed it.
    pub cookie: Option<&'a str>,
    /// Unix seconds, from the real clock.
    pub now: i64,
}

pub struct Access<S> {
    pub contract: Contract,
    pub key: SessionKey,
    pub admins: BTreeSet<i64>,
    pub store: S,
}

/// `request.query_params.get(name)`: the last value given.
fn query_param(query: &str, name: &str) -> Option<String> {
    form_urlencoded::parse(query.as_bytes())
        .filter(|(k, _)| k == name)
        .last()
        .map(|(_, v)| v.into_owned())
}

fn is_admin(caller: &Caller) -> bool {
    match caller {
        Caller::HardcodedAdmin => true,
        Caller::User { role, .. } => role == "admin",
        Caller::Anonymous => false,
    }
}

impl<S: AccessStore> Access<S> {
    fn resolver(&self) -> Resolver<'_, S> {
        Resolver {
            contract: &self.contract,
            key: &self.key,
            admins: &self.admins,
            store: &self.store,
        }
    }

    /// `effective_permissions(user)`.
    async fn matrix(&self, role: &str, tabs: Option<&[String]>) -> Result<Matrix, Refusal> {
        let base = match self.store.role_permissions(role).await {
            Ok(rows) => permissions::stored(&self.contract, role, &rows),
            Err(error) => {
                let reason = error.reason;
                tracing::error!(role, reason = reason.as_str(), error = %error.message,
                    "the role matrix is unread");
                if reason != Reason::Session {
                    return Err(Refusal::Unresolved(Unresolved::Unavailable(reason)));
                }
                permissions::coded(&self.contract, role)
            }
        };
        Ok(permissions::apply_feature_override(
            &self.contract,
            base,
            tabs,
            role,
        ))
    }

    /// Run `route`'s gates for `ask`.
    pub async fn gates(&self, route: &ApiRoute, ask: &Ask<'_>) -> Verdict {
        let mut caller: Option<Caller> = None;
        let mut matrix: Option<Matrix> = None;
        for dependency in &route.dependencies {
            let gate = match dependency {
                Dependency::Gate(gate) => gate,
                Dependency::Opaque { .. } => return Verdict::Reached,
            };
            if matches!(gate, Gate::ApiGate)
                && self.contract.public_api_paths.contains(&url_path(ask.path))
            {
                continue;
            }
            if caller.is_none() {
                match self.resolver().resolve(ask.cookie, ask.now).await {
                    Ok(resolved) => caller = Some(resolved),
                    Err(why) => return Verdict::Refused(Refusal::Unresolved(why)),
                }
            }
            let Some(who) = caller.as_ref() else {
                unreachable!("resolved just above");
            };
            if *who == Caller::Anonymous {
                return Verdict::Refused(Refusal::Unauthenticated);
            }
            let refused = |detail: String| Verdict::Refused(Refusal::Forbidden(detail));
            match gate {
                Gate::ApiGate => {
                    let internal = query_param(ask.query, "sales_type")
                        .is_some_and(|v| py_lower_strip(&v) == "internal");
                    if internal && !is_admin(who) {
                        return refused("sales_type=internal is admin-only".into());
                    }
                }
                Gate::RequireUser => {}
                Gate::RequireAdmin => {
                    if !is_admin(who) {
                        return refused("Admin access required".into());
                    }
                }
                Gate::RequirePermission { feature, action } => {
                    let Caller::User { role, tabs } = who else {
                        continue;
                    };
                    if matrix.is_none() {
                        match self.matrix(role, tabs.as_deref()).await {
                            Ok(found) => matrix = Some(found),
                            Err(refusal) => return Verdict::Refused(refusal),
                        }
                    }
                    let allowed = matrix
                        .as_ref()
                        .and_then(|m| m.get(feature))
                        .is_some_and(|a| a.allows(action));
                    if !allowed {
                        return refused(format!("No {action} access to {feature}"));
                    }
                }
                Gate::RequireAnyPermission { features, action } => {
                    let Caller::User { role, tabs } = who else {
                        continue;
                    };
                    if matrix.is_none() {
                        match self.matrix(role, tabs.as_deref()).await {
                            Ok(found) => matrix = Some(found),
                            Err(refusal) => return Verdict::Refused(refusal),
                        }
                    }
                    let any = features.iter().any(|f| {
                        matrix
                            .as_ref()
                            .and_then(|m| m.get(f))
                            .is_some_and(|a| a.allows(action))
                    });
                    if !any {
                        return refused(format!("No {action} access to {}", features.join(" or ")));
                    }
                }
            }
        }
        Verdict::Reached
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future, ready};

    use super::super::contract::{ApiRoute, Contract, RouteSpec};
    use super::super::permissions::StoredPermission;
    use super::super::session::Unresolved;
    use super::super::signer::{self, SessionKey};
    use super::super::store::{AccessStore, UserRow};
    use super::{Access, Ask, Refusal, Verdict};
    use crate::outage::{ReadError, Reason};

    fn trend(contract: &Contract) -> &ApiRoute {
        contract
            .routes
            .iter()
            .find_map(|r| match r {
                RouteSpec::Api(a) if a.path == "/api/revenue/trend" => Some(a),
                _ => None,
            })
            .expect("the contract lists the trend")
    }

    /// The contract's own test: what it promises this service can keep.
    #[test]
    fn the_embedded_contract_loads_and_every_pattern_compiles() {
        let contract = Contract::load().expect("the embedded contract");
        contract.compile().expect("every pattern");
        assert!(!trend(&contract).rate_limits.is_empty());
    }

    /// The three stores in memory, each answering or failing as told.
    struct Told {
        users: Result<Option<UserRow>, Reason>,
        bot: Result<Option<Option<String>>, Reason>,
        matrix: Result<Vec<StoredPermission>, Reason>,
    }

    fn told<T>(answer: Result<T, Reason>) -> Result<T, ReadError> {
        answer.map_err(|reason| ReadError::new(reason, "as told"))
    }

    impl AccessStore for Told {
        fn dashboard_user(
            &self,
            _user_id: i64,
        ) -> impl Future<Output = Result<Option<UserRow>, ReadError>> + Send {
            ready(told(self.users.clone()))
        }

        fn bot_status(
            &self,
            _user_id: i64,
        ) -> impl Future<Output = Result<Option<Option<String>>, ReadError>> + Send {
            ready(told(self.bot.clone()))
        }

        fn role_permissions(
            &self,
            _role: &str,
        ) -> impl Future<Output = Result<Vec<StoredPermission>, ReadError>> + Send {
            ready(told(self.matrix.clone()))
        }
    }

    const NOW: i64 = 1_800_000_000;
    const ADMIN: i64 = 7;

    fn approved(tabs: Option<&str>) -> Option<UserRow> {
        Some(UserRow {
            role: "viewer".into(),
            status: "approved".into(),
            allowed_features: tabs.map(str::to_owned),
        })
    }

    /// The trend's gates for the holder of `user_id`'s cookie, or for nobody.
    async fn gated(store: Told, user_id: Option<i64>) -> Verdict {
        let contract = Contract::load().unwrap();
        let key = SessionKey::derive(b"a test's key", contract.session.salt.as_bytes());
        let cookie =
            user_id.map(|id| signer::dumps(&format!(r#"{{"user_id":{id}}}"#), &key, NOW - 60));
        let access = Access {
            contract,
            key,
            admins: [ADMIN].into(),
            store,
        };
        let ask = Ask {
            path: "/api/revenue/trend",
            query: "period=week",
            cookie: cookie.as_deref(),
            now: NOW,
        };
        access.gates(trend(&access.contract), &ask).await
    }

    fn unresolved(why: Unresolved) -> Verdict {
        Verdict::Refused(Refusal::Unresolved(why))
    }

    #[tokio::test]
    async fn a_list_that_failed_its_statement_ends_as_it_does_in_the_app() {
        for reason in Reason::ALL {
            let store = |users, bot| Told {
                users,
                bot,
                matrix: Ok(Vec::new()),
            };
            let users = gated(store(Err(reason), Ok(None)), Some(5)).await;
            let bot = gated(store(Ok(None), Err(reason)), Some(5)).await;
            if reason == Reason::Session {
                assert_eq!(users, unresolved(Unresolved::UserListFailed));
                assert_eq!(bot, unresolved(Unresolved::BotListFailed));
            } else {
                // This service's own trouble: never a 401.
                assert_eq!(users, unresolved(Unresolved::Unavailable(reason)));
                assert_eq!(bot, unresolved(Unresolved::Unavailable(reason)));
            }
        }
    }

    #[tokio::test]
    async fn an_unread_matrix_is_the_codes_only_when_its_statement_failed() {
        for reason in Reason::ALL {
            let store = |tabs| Told {
                users: Ok(approved(tabs)),
                bot: Ok(None),
                matrix: Err(reason),
            };
            let as_the_level = gated(store(None), Some(5)).await;
            let without_the_tab = gated(store(Some("traffic")), Some(5)).await;
            if reason == Reason::Session {
                assert_eq!(as_the_level, Verdict::Reached);
                // The person's own tabs were read, and still narrow it.
                assert_eq!(
                    without_the_tab,
                    Verdict::Refused(Refusal::Forbidden("No view access to dashboard".into()))
                );
            } else {
                let refused = unresolved(Unresolved::Unavailable(reason));
                assert_eq!(as_the_level, refused);
                assert_eq!(without_the_tab, refused);
            }
        }
    }

    #[tokio::test]
    async fn who_needs_no_list_is_not_stopped_by_an_unread_one() {
        for reason in Reason::ALL {
            let store = || Told {
                users: Err(reason),
                bot: Err(reason),
                matrix: Err(reason),
            };
            assert_eq!(gated(store(), Some(ADMIN)).await, Verdict::Reached);
            assert_eq!(
                gated(store(), None).await,
                Verdict::Refused(Refusal::Unauthenticated)
            );
        }
    }
}
