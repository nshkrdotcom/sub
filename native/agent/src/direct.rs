//! Remote Direct authorization and acquisition of the configured standalone
//! subd. The actual workload/lease belongs exclusively to that native helper.
use super::*;

impl Agent {
    async fn authorize_direct(
        self: &Arc<Self>,
        access: &Access,
        body: &Value,
    ) -> io::Result<(Value, u64)> {
        let ns = id(&body["namespace_id"])?;
        if body["host_id"] != self.host.host_id
            || access.principal.is_empty()
            || !access.rights.iter().any(|r| r == "direct")
            || !access.namespaces.iter().any(|n| n == ns)
        {
            return Err(denied());
        }
        let slot = self
            .ordinary
            .clone()
            .try_acquire_owned()
            .map_err(|_| denied())?;
        let this = self.clone();
        let access = access.clone();
        let body = body.clone();
        // The permit belongs to the actual blocking job, including after a
        // caller/setup deadline. A timed out join never frees a live task.
        tokio::task::spawn_blocking(move || {
            let _slot = slot;
            let profile = this.profile(&access, &body)?;
            let lease = profile.direct.as_ref().ok_or_else(denied)?.lease_ms;
            let spec = profile.direct_spec(&body["args"], &body["spawn_options"])?;
            Ok((spec, lease))
        })
        .await
        .map_err(io::Error::other)?
    }
    pub(crate) async fn plan_direct(
        self: &Arc<Self>,
        access: &Access,
        body: &Value,
    ) -> io::Result<Value> {
        keys(
            body,
            "host_id namespace_id profile_id profile_sha256 args spawn_options",
        )?;
        let (spec, lease) = self.authorize_direct(access, body).await?;
        Ok(
            json!({"host_id":self.host.host_id,"namespace_id":body["namespace_id"],
            "profile_id":body["profile_id"],"profile_sha256":body["profile_sha256"],"spec":spec,
            "lease_ms":lease,"protocol":[3,0],"native_version":env!("CARGO_PKG_VERSION"),
            "platform":if cfg!(windows) {"windows"} else {"linux"}}),
        )
    }
    pub(crate) async fn direct(
        self: Arc<Self>,
        mut tls: Tls,
        pin: String,
        access: Access,
        body: Value,
        mut response: Value,
        deadline: Instant,
    ) -> io::Result<()> {
        keys(
            &body,
            "host_id namespace_id profile_id profile_sha256 args spawn_options session_id incarnation spec",
        )?;
        let subject = Subject::control([
            id(&body["namespace_id"])?,
            id(&body["session_id"])?,
            id(&body["incarnation"])?,
        ])?;
        let (spec, lease) = timeout_at(deadline, self.authorize_direct(&access, &body)).await??;
        if body["spec"] != spec {
            return Err(denied());
        }
        let guardian = self.host.direct_guardian.as_ref().ok_or_else(denied)?;
        let mut charge = self.budgets.route(&access.principal, true)?;
        let path = guardian.path.clone();
        let digest = guardian.sha256.clone();
        let slot = self
            .ordinary
            .clone()
            .try_acquire_owned()
            .map_err(|_| denied())?;
        let verification = tokio::task::spawn_blocking(move || {
            let _slot = slot;
            verified(&path, &digest)?;
            sub_custody::vm_identity(std::process::id())
        });
        let agent_identity = match async {
            timeout_at(deadline, verification)
                .await?
                .map_err(io::Error::other)?
        }
        .await
        {
            Ok(identity) => identity,
            Err(error) => {
                charge.release_unstarted();
                return Err(error);
            }
        };
        let remaining = deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .min(60_000) as u64;
        if remaining == 0 {
            charge.release_unstarted();
            return Err(io::ErrorKind::TimedOut.into());
        }
        let args = vec![
            "remote-owner".into(),
            self.host.host_id.clone(),
            text(&body["namespace_id"])?.into(),
            text(&body["session_id"])?.into(),
            text(&body["incarnation"])?.into(),
            std::process::id().to_string(),
            agent_identity.clone(),
            lease.to_string(),
            remaining.to_string(),
        ];
        let creator = self
            .ordinary
            .clone()
            .try_acquire_owned()
            .map_err(|_| denied())?;
        let (mut child, reader, writer) =
            match helper::Child::spawn(&guardian.path, &args, deadline, creator, charge.clone())
                .await
            {
                Ok(value) => value,
                Err(error) => {
                    return Err(error);
                }
            };
        let result=async {
            response["status"]=json!("ok");
            response["body"]=json!({"host_id":self.host.host_id,"namespace_id":body["namespace_id"],
                "session_id":body["session_id"],"incarnation":body["incarnation"],"agent_identity":agent_identity,
                "lease_ms":lease,"protocol":[3,0]});
            timeout_at(deadline,send(&mut tls,&response)).await??;
            self.relay(tls,sub_wire::packets(reader),sub_wire::writer(writer),relay::Route { charge:charge.clone(),
                subject,epoch:1,next:1,startup_end:deadline,fingerprint:pin,access,
                profile:text(&body["profile_id"])?.into(),policy:relay::Policy::Direct {spec,agent_identity}
            }).await
        }.await;
        // The relay owns its pipe halves. On every exit they close before
        // waiting the exact helper. Its own finite native cleanup may continue
        // after caller loss; this charged task never launches a replacement.
        let waited = child.wait().await;
        charge.release_direct(matches!(result, Ok(true)), waited.is_ok());
        waited?;
        result.map(|_| ())
    }
}
