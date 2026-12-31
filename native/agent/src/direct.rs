//! One authenticated original controller owns one configured standalone subd.
//! The agent relays proof; only that helper can acquire and retire the Root.
use super::*;
use crate::relay::{Evidence,Route};

impl Agent {
    async fn authorize_direct(self:&Arc<Self>,access:&Access,body:&Value,method:&str)
        ->io::Result<(Value,String,u64,File)> {
        let extra=if method=="direct"{" spec_sha256"}else{""};
        keys(body,&format!("host_id namespace_id profile_id profile_sha256 args spawn_options session_id incarnation{extra}"))?;
        let namespace=id(&body["namespace_id"])?;id(&body["session_id"])?;id(&body["incarnation"])?;
        if body["host_id"]!=self.host.host_id || !access.rights.iter().any(|right|right=="direct")
            || !access.namespaces.iter().any(|allowed|allowed==namespace) {return Err(denied());}
        let profile=self.profile_async(access,body).await?;
        let spec=profile.direct_spec(&body["args"],&body["spawn_options"])?;
        let policy=profile.direct.as_ref().ok_or_else(denied)?;
        let helper=self.host.direct_helpers.get(&policy.variant).ok_or_else(denied)?.clone();
        Ok((spec,policy.variant.clone(),policy.lease_ms,helper))
    }
    pub(super) async fn direct(self:&Arc<Self>,mut tls:Tls,pin:&str,access:&Access,method:&str,
        body:Value,mut reply:Value,end:Instant)->io::Result<()> {
        let approved=timeout_at(end,self.authorize_direct(access,&body,method)).await;
        let (spec,variant,lease_ms,helper)=match approved {
            Ok(Ok(value))=>value,
            result=>{
                let busy=matches!(&result,Ok(Err(error)) if error.kind()==io::ErrorKind::WouldBlock);
                reply["status"]="rejected".into();reply["error"]=json!({"code":if busy{"busy"}else{"unauthorized"},
                    "stage":method,"retry":if busy{"safe"}else{"never"},"detail":{"effect":"not_applied"}});
                return send(&mut tls,&reply).await;
            }
        };
        let raw=encode_json(&spec)?;let spec_sha=hash(&raw);
        if raw.len()>245_504{return Err(invalid());}
        if method=="direct_plan" {
            reply["status"]="ok".into();
            reply["body"]=json!({"host_id":self.host.host_id,"namespace_id":body["namespace_id"],
                "session_id":body["session_id"],"incarnation":body["incarnation"],
                "profile_id":body["profile_id"],"profile_sha256":body["profile_sha256"],
                "raw_spec_b64":STANDARD.encode(raw),"spec_sha256":spec_sha,
                "helper_sha256":helper.sha256,"variant":variant,"lease_ms":lease_ms});
            return timeout_at(end,send(&mut tls,&reply)).await?;
        }
        if body["spec_sha256"]!=spec_sha{return Err(denied());}
        let charge=self.route_charge(access)?;
        let path=helper.path.clone();let digest=helper.sha256.clone();
        let slot=self.ordinary.clone().try_acquire_owned().map_err(|_|io::ErrorKind::WouldBlock)?;
        let verification=tokio::task::spawn_blocking(move||{let _held=slot;verified(&path,&digest)});
        timeout_at(end,verification).await?.map_err(io::Error::other)??;
        let namespace=id(&body["namespace_id"])?;let session=id(&body["session_id"])?;let incarnation=id(&body["incarnation"])?;
        #[cfg(target_os="linux")]
        let agent_identity=sub_custody::linux::vm_identity(std::process::id())?;
        #[cfg(windows)]
        let agent_identity=sub_custody::windows::vm_identity(std::process::id())?;
        let remaining=end.checked_duration_since(Instant::now()).ok_or(io::ErrorKind::TimedOut)?.as_millis();
        let remaining=u64::try_from(remaining).map_err(|_|invalid())?;
        if remaining==0{return Err(io::ErrorKind::TimedOut.into());}
        let startup_end=sub_custody::local_channel::monotonic_millis()?.checked_add(remaining).ok_or_else(invalid)?;
        let args=vec!["remote-owner".into(),self.host.host_id.clone(),namespace.into(),session.into(),incarnation.into(),
            std::process::id().to_string(),agent_identity.clone(),lease_ms.to_string(),startup_end.to_string()];
        let mut route=Route {id:hex::encode(sub_custody::random()?),pin:pin.into(),access:access.clone(),
            profile:text(&body["profile_id"])?.into(),subject:Subject::control([namespace,session,incarnation])?,
            epoch:0,next:1,claim:body.clone(),direct_spec:Some(spec),startup_end:end};
        // Complete all fallible identity construction before the child exists.
        let (mut child,input,output)=helper::spawn(&helper.path,&args,end).await?;
        let mut input=sub_wire::packets(input);let mut output=sub_wire::writer(output);
        let mut evidence=Evidence::default();
        let result=async {
            reply["status"]="ok".into();reply["body"]=json!({"host_id":self.host.host_id,"namespace_id":namespace,
                "session_id":session,"incarnation":incarnation,"profile_id":body["profile_id"],
                "profile_sha256":body["profile_sha256"],"spec_sha256":spec_sha,
                "helper_sha256":helper.sha256,"variant":variant,"lease_ms":lease_ms,"agent_identity":agent_identity});
            timeout_at(end,send(&mut tls,&reply)).await??;
            self.clone().relay(tls,&mut input,&mut output,&mut route,&mut evidence).await
        }.await;
        drop(output);
        let input_closed=child.close_input().await;
        let closed=self.pairs.close(&route.id);
        let pair_table_ok=closed.is_ok();
        let pairs=closed.unwrap_or_default();
        // Withdrawal never renews. Preserve the native reader to observe the
        // original guardian's post-cleanup receipt, even after client loss.
        let mut drain_ok=true;
        loop {
            match input.try_next().await {
                Ok(Some(packet))=>match Frame::decode(packet).and_then(|frame|evidence.observe(&frame,route.subject)) {
                    Ok(())=>{},Err(_)=>{drain_ok=false;break;}
                },
                Ok(None)=>break,Err(_)=>{drain_ok=false;break;}
            }
        }
        drop(input);
        let output_closed=child.close_output().await;
        let waited=child.wait().await;
        for binding in pairs{binding.wait().await;}
        if waited.is_err() || input_closed.is_err() || output_closed.is_err() || !pair_table_ok ||
            (evidence.start_forwarded&&(!evidence.ceased&&!evidence.negative_start||!drain_ok)) {
            self.retain_debt(route.id,route.subject,charge,"native_scope_or_helper_disposal_unresolved");
        }else{drop(charge);}
        waited?;result
    }
}
