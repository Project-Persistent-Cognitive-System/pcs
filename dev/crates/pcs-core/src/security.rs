use std::{
    collections::HashMap,
    fmt,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, PoisonError,
    },
};

use arc_swap::ArcSwap;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::SecurityError;

/// Ordered from untrusted input to a verified principal or trusted kernel operation.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
pub enum IntegrityLevel {
    UntrustedExternal = 0,
    TrustedPeer = 1,
    PrincipalVerified = 2,
}

/// Routing and storage key. Possession of a key confers no authority.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
pub struct ArenaKey(pub Arc<str>);

impl From<&str> for ArenaKey {
    fn from(value: &str) -> Self {
        Self(Arc::from(value))
    }
}

impl AsRef<str> for ArenaKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ArenaKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_ref())
    }
}

/// The derived order is for map keys only. Use `join` or `can_flow_to` for IFC.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, JsonSchema,
)]
pub enum ConfidentialityScope {
    Public,
    ArenaScoped(ArenaKey),
    PrincipalPrivate,
}

impl ConfidentialityScope {
    pub fn join(&self, other: &Self) -> Self {
        match (self, other) {
            (Self::Public, scope) | (scope, Self::Public) => scope.clone(),
            (Self::ArenaScoped(a), Self::ArenaScoped(b)) if a == b => self.clone(),
            _ => Self::PrincipalPrivate,
        }
    }

    pub fn can_flow_to(&self, target: &Self) -> bool {
        match (self, target) {
            (Self::Public, _) | (_, Self::PrincipalPrivate) => true,
            (Self::ArenaScoped(a), Self::ArenaScoped(b)) => a == b,
            _ => false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SecurityLabel {
    pub integrity: IntegrityLevel,
    pub confidentiality: ConfidentialityScope,
}

impl SecurityLabel {
    pub fn combine(&self, other: &Self) -> Self {
        Self {
            integrity: self.integrity.min(other.integrity),
            confidentiality: self.confidentiality.join(&other.confidentiality),
        }
    }

    pub fn can_flow_to(&self, target: &ConfidentialityScope) -> bool {
        self.confidentiality.can_flow_to(target)
    }
}

/// Private mint identity. Pointer equality is not exposed through diagnostics.
#[derive(Debug)]
struct RegistrySeal;

impl PartialEq for RegistrySeal {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for RegistrySeal {}

static NEXT_REGISTRY_ID: AtomicU64 = AtomicU64::new(1);

/// Capability sealed by the registrar. It has no wire representation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArenaCap {
    registry_id: u64,
    key: ArenaKey,
    clearance: ConfidentialityScope,
    epoch: u64,
    seal: Arc<RegistrySeal>,
}

impl ArenaCap {
    pub fn key(&self) -> &ArenaKey {
        &self.key
    }

    pub fn clearance(&self) -> &ConfidentialityScope {
        &self.clearance
    }
}

type ActiveArenas = HashMap<ArenaKey, (u64, ConfidentialityScope)>;

struct Registry {
    id: u64,
    seal: Arc<RegistrySeal>,
    active: ArcSwap<ActiveArenas>,
}

/// The host-only mint. The mutex serializes publication, never verification.
pub struct ArenaRegistrar {
    state: Arc<Registry>,
    last_epoch: Mutex<u64>,
}

/// A read-only view of the mint's current capabilities.
#[derive(Clone)]
pub struct ArenaVerifier {
    state: Arc<Registry>,
}

pub fn create_arena_registry() -> (Arc<ArenaRegistrar>, ArenaVerifier) {
    let state = Arc::new(Registry {
        id: NEXT_REGISTRY_ID.fetch_add(1, Ordering::Relaxed),
        seal: Arc::new(RegistrySeal),
        active: ArcSwap::from_pointee(HashMap::new()),
    });
    let registrar = Arc::new(ArenaRegistrar {
        state: Arc::clone(&state),
        last_epoch: Mutex::new(0),
    });
    (registrar, ArenaVerifier { state })
}

impl ArenaRegistrar {
    pub fn mint_or_rotate(
        &self,
        key: ArenaKey,
        clearance: ConfidentialityScope,
    ) -> Result<ArenaCap, SecurityError> {
        if matches!(&clearance, ConfidentialityScope::ArenaScoped(scoped) if scoped != &key) {
            return Err(SecurityError::ConfidentialityFlowBlocked);
        }

        let mut last_epoch = self
            .last_epoch
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let epoch = last_epoch
            .checked_add(1)
            .ok_or_else(|| SecurityError::ExpiredArenaCap {
                arena: key.to_string(),
            })?;
        *last_epoch = epoch;
        let mut next = (**self.state.active.load()).clone();
        next.insert(key.clone(), (epoch, clearance.clone()));
        self.state.active.store(Arc::new(next));
        Ok(self.cap(key, clearance, epoch))
    }

    pub fn revoke(&self, key: &ArenaKey) -> bool {
        let _write = self
            .last_epoch
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let active = self.state.active.load();
        if !active.contains_key(key) {
            return false;
        }
        let mut next = (**active).clone();
        next.remove(key);
        self.state.active.store(Arc::new(next));
        true
    }

    pub fn get_active_cap(&self, key: &ArenaKey) -> Option<ArenaCap> {
        let active = self.state.active.load();
        let (epoch, clearance) = active.get(key)?;
        Some(self.cap(key.clone(), clearance.clone(), *epoch))
    }

    fn cap(&self, key: ArenaKey, clearance: ConfidentialityScope, epoch: u64) -> ArenaCap {
        ArenaCap {
            registry_id: self.state.id,
            key,
            clearance,
            epoch,
            seal: Arc::clone(&self.state.seal),
        }
    }
}

impl ArenaVerifier {
    pub fn verify(&self, cap: &ArenaCap) -> Result<(), SecurityError> {
        if cap.registry_id != self.state.id || !Arc::ptr_eq(&cap.seal, &self.state.seal) {
            return Err(SecurityError::InvalidArenaCap {
                expected: self.state.id,
                actual: cap.registry_id,
            });
        }
        match self.state.active.load().get(cap.key()) {
            Some((epoch, clearance)) if *epoch == cap.epoch && clearance == cap.clearance() => {
                Ok(())
            }
            _ => Err(SecurityError::ExpiredArenaCap {
                arena: cap.key().to_string(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn security_rotation_revoke_and_remint_invalidate_older_epochs() -> Result<(), SecurityError> {
        let (registrar, verifier) = create_arena_registry();
        let key = ArenaKey::from("room");
        let first = registrar.mint_or_rotate(key.clone(), ConfidentialityScope::Public)?;
        assert_eq!(registrar.get_active_cap(&key).as_ref(), Some(&first));
        verifier.verify(&first)?;
        let second = registrar
            .mint_or_rotate(key.clone(), ConfidentialityScope::ArenaScoped(key.clone()))?;
        assert!(matches!(
            verifier.verify(&first),
            Err(SecurityError::ExpiredArenaCap { .. })
        ));
        verifier.verify(&second)?;
        assert!(registrar.revoke(&key));
        assert!(registrar.get_active_cap(&key).is_none());
        let third = registrar.mint_or_rotate(key, ConfidentialityScope::Public)?;
        assert!(matches!(
            verifier.verify(&second),
            Err(SecurityError::ExpiredArenaCap { .. })
        ));
        verifier.verify(&third)?;
        Ok(())
    }

    #[test]
    fn security_lattice_is_commutative_associative_and_uses_real_upper_bounds() {
        let scopes = [
            ConfidentialityScope::Public,
            ConfidentialityScope::ArenaScoped("a".into()),
            ConfidentialityScope::ArenaScoped("b".into()),
            ConfidentialityScope::PrincipalPrivate,
        ];
        assert_eq!(scopes[1].join(&scopes[2]), scopes[3]);
        assert!(!scopes[1].can_flow_to(&scopes[2]));
        for a in &scopes {
            assert_eq!(&a.join(a), a);
            for b in &scopes {
                let joined = a.join(b);
                assert_eq!(joined, b.join(a));
                assert!(a.can_flow_to(&joined) && b.can_flow_to(&joined));
                for c in &scopes {
                    assert_eq!(joined.join(c), a.join(&b.join(c)));
                    if a.can_flow_to(c) && b.can_flow_to(c) {
                        assert!(joined.can_flow_to(c));
                    }
                }
            }
        }
        let one = SecurityLabel {
            integrity: IntegrityLevel::PrincipalVerified,
            confidentiality: scopes[1].clone(),
        };
        let two = SecurityLabel {
            integrity: IntegrityLevel::UntrustedExternal,
            confidentiality: scopes[2].clone(),
        };
        assert_eq!(
            one.combine(&two),
            SecurityLabel {
                integrity: IntegrityLevel::UntrustedExternal,
                confidentiality: ConfidentialityScope::PrincipalPrivate,
            }
        );
    }
}
