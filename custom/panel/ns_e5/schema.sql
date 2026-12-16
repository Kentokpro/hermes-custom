-- Candidate 022_e5_registry on top of HermesExt 017 and R33. Stage only.
-- Run inside the owner's transaction. Automatic import is a separate, fenced install step.
CREATE SCHEMA e5;
REVOKE ALL ON SCHEMA e5 FROM PUBLIC;
CREATE TABLE e5.releases (
  component text PRIMARY KEY, version int NOT NULL, installed timestamptz NOT NULL DEFAULT now(),
  digest text, writable boolean NOT NULL DEFAULT false
);
INSERT INTO e5.releases VALUES ('registry',1);
CREATE TABLE e5.manager (
  id uuid PRIMARY KEY, label text NOT NULL, telegram_id bigint NOT NULL UNIQUE,
  is_owner boolean NOT NULL DEFAULT false, enabled boolean NOT NULL DEFAULT true
);
-- A writer is an audit principal, never a login or a grant. For a known manager its
-- ID is exactly the manager's ID. A provisionally labelled web writer has no
-- Telegram identity or owner rights, and can represent at most one verified pair.
CREATE TABLE e5.writer (
  id uuid PRIMARY KEY, manager uuid UNIQUE REFERENCES e5.manager,
  web_label text UNIQUE, enabled boolean NOT NULL DEFAULT true,
  provisional boolean GENERATED ALWAYS AS (manager IS NULL) STORED,
  UNIQUE(id,provisional),
  CHECK((manager IS NOT NULL AND manager=id AND web_label IS NULL)
     OR (manager IS NULL AND web_label IS NOT NULL AND length(btrim(web_label)) BETWEEN 1 AND 100))
);
CREATE FUNCTION e5.register_writer() RETURNS trigger LANGUAGE plpgsql
  SET search_path=pg_catalog,pg_temp AS $writer$
BEGIN
  INSERT INTO e5.writer(id,manager) VALUES (NEW.id, NEW.id);
  RETURN NEW;
END $writer$;
REVOKE ALL ON FUNCTION e5.register_writer() FROM PUBLIC;
CREATE TRIGGER e5_manager_writer AFTER INSERT ON e5.manager
  FOR EACH ROW EXECUTE FUNCTION e5.register_writer();
CREATE TABLE e5.identity (
  channel text CHECK(channel IN ('telegram','group','workspace_web','chatgpt_rdc')),
  account text NOT NULL, actor text NOT NULL, manager uuid NOT NULL,
  provisional boolean NOT NULL DEFAULT false,
  auth_epoch uuid NOT NULL DEFAULT gen_random_uuid(),
  pending_auth boolean NOT NULL DEFAULT false,
  generation_hash text CHECK(generation_hash ~ '^[0-9a-f]{64}$'),
  CHECK(NOT provisional OR channel='workspace_web'),
  FOREIGN KEY(manager,provisional) REFERENCES e5.writer(id,provisional),
  PRIMARY KEY(channel,account,actor)
);
CREATE UNIQUE INDEX one_provisional_pair ON e5.identity(manager) WHERE provisional;
-- Only exact occurrences already allowed by the source. See ns_e5.authority.
-- The authenticated Worker can read but cannot mint, renew, or transplant grants.
CREATE TABLE e5.source_scope (
  channel text NOT NULL, account text NOT NULL, actor text NOT NULL, occurrence_id uuid NOT NULL,
  source_kind text NOT NULL, source_ref text NOT NULL, account_ref text,
  valid_until timestamptz NOT NULL,
  writer_epoch uuid NOT NULL,
  grant_epoch uuid NOT NULL,
  pinned_sha text, pinned_status text NOT NULL, pinned_route jsonb NOT NULL, audience text,
  PRIMARY KEY(channel, account, actor, occurrence_id),
  FOREIGN KEY(channel, account, actor) REFERENCES e5.identity
);
CREATE TABLE e5.profile (
  project_id uuid PRIMARY KEY REFERENCES public.hermes_ext_projects, rev bigint NOT NULL CHECK(rev>0),
  kind text CHECK (kind IN ('finite','ongoing')), state text CHECK(state IN ('draft','active','paused','completed','cancelled')),
  archived boolean NOT NULL DEFAULT false, data jsonb NOT NULL DEFAULT '{}',
  checked_at timestamptz, changed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX profile_state ON e5.profile(archived,state);
CREATE TABLE e5.alias (
  normalized text PRIMARY KEY, name text NOT NULL, project_id uuid NOT NULL REFERENCES public.hermes_ext_projects
);
CREATE TABLE e5.direction (
  id uuid PRIMARY KEY, name text NOT NULL, normalized text UNIQUE NOT NULL
);
CREATE TABLE e5.direction_link (
  project_id uuid REFERENCES public.hermes_ext_projects, direction_id uuid REFERENCES e5.direction,
  main boolean NOT NULL DEFAULT false, active boolean NOT NULL DEFAULT true,
  PRIMARY KEY(project_id,direction_id)
);
CREATE UNIQUE INDEX one_main ON e5.direction_link(project_id) WHERE main AND active;
CREATE TABLE e5.person (
  id uuid PRIMARY KEY, name text NOT NULL, aliases text[] NOT NULL DEFAULT '{}',
  categories text[] NOT NULL DEFAULT '{}', manager uuid UNIQUE REFERENCES e5.manager,
  is_hermes boolean NOT NULL DEFAULT false, rev bigint NOT NULL DEFAULT 1,
  CHECK(NOT is_hermes OR manager IS NULL)
);
CREATE UNIQUE INDEX main_hermes ON e5.person(is_hermes) WHERE is_hermes;
CREATE TABLE e5.person_identity (
  channel text, account text, external_id text, person_id uuid NOT NULL REFERENCES e5.person,
  basis text NOT NULL, PRIMARY KEY(channel,account,external_id)
);
CREATE TABLE e5.role (
  project_id uuid REFERENCES public.hermes_ext_projects, person_id uuid REFERENCES e5.person,
  role text NOT NULL, responsibility text NOT NULL, basis text NOT NULL,
  since timestamptz DEFAULT now(), until_at timestamptz,
  PRIMARY KEY(project_id,person_id,role,since), CHECK (until_at IS NULL OR until_at>=since)
);
CREATE UNIQUE INDEX e5_current_role ON e5.role(project_id,person_id,role) WHERE until_at IS NULL;
CREATE INDEX person_roles ON e5.role(person_id,project_id);
CREATE TABLE e5.part (
  id uuid PRIMARY KEY, project_id uuid NOT NULL REFERENCES public.hermes_ext_projects,
  kind text NOT NULL CHECK (kind IN ('module','stage')), title text NOT NULL,
  state text NOT NULL CHECK(state IN ('planned','active','paused','completed','cancelled')),
  details jsonb NOT NULL, responsible uuid REFERENCES e5.person, rev bigint NOT NULL DEFAULT 1,
  UNIQUE(project_id,id,kind)
);
CREATE TABLE e5.series (
  id uuid PRIMARY KEY, rule text NOT NULL, paused boolean NOT NULL DEFAULT false, rev bigint NOT NULL DEFAULT 1
);
CREATE TABLE e5.task (
  id uuid PRIMARY KEY, number bigint GENERATED ALWAYS AS IDENTITY UNIQUE, rev bigint NOT NULL DEFAULT 1,
  title text NOT NULL CHECK(char_length(title) BETWEEN 1 AND 300),
  original text NOT NULL, author uuid NOT NULL REFERENCES e5.writer,
  state text NOT NULL CHECK(state IN ('candidate','accepted','working','waiting','review','done','cancelled')),
  source jsonb NOT NULL, data jsonb NOT NULL DEFAULT '{}', priority int NOT NULL DEFAULT 0,
  parent uuid REFERENCES e5.task, required boolean NOT NULL DEFAULT true,
  responsible uuid REFERENCES e5.person, next_actor uuid REFERENCES e5.person,
  receiver uuid REFERENCES e5.manager, personal uuid REFERENCES e5.manager,
  due date, due_at timestamptz, due_info jsonb,
  series_id uuid REFERENCES e5.series, period text, previous uuid REFERENCES e5.task,
  current_result int, checked_at timestamptz, changed_at timestamptz NOT NULL DEFAULT now(),
  CHECK (parent IS DISTINCT FROM id AND previous IS DISTINCT FROM id),
  CHECK (personal IS NULL OR personal=receiver AND receiver IS NOT NULL),
  CHECK ((series_id IS NULL)=(period IS NULL)), UNIQUE(series_id,period),
  CHECK(state NOT IN ('review','done') OR current_result IS NOT NULL)
);
CREATE INDEX task_state ON e5.task(state,due,number);
CREATE INDEX task_parent ON e5.task(parent);
CREATE TABLE e5.task_project (
  task_id uuid REFERENCES e5.task, project_id uuid REFERENCES public.hermes_ext_projects, active boolean NOT NULL,
  module_id uuid, stage_id uuid, module_kind text GENERATED ALWAYS AS ('module'::text) STORED,
  stage_kind text GENERATED ALWAYS AS ('stage'::text) STORED,
  FOREIGN KEY(project_id,module_id,module_kind) REFERENCES e5.part(project_id,id,kind),
  FOREIGN KEY(project_id,stage_id,stage_kind) REFERENCES e5.part(project_id,id,kind),
  PRIMARY KEY(task_id,project_id)
);
CREATE INDEX by_project ON e5.task_project(project_id,task_id) WHERE active;
CREATE TABLE e5.assignment (
  task_id uuid REFERENCES e5.task, person_id uuid REFERENCES e5.person,
  contribution text NOT NULL, state text NOT NULL, waiting text, delivered text, basis text NOT NULL,
  PRIMARY KEY(task_id,person_id)
);
CREATE INDEX by_assignee ON e5.assignment(person_id,task_id);
CREATE TABLE e5.plan (
  manager uuid REFERENCES e5.writer, task_id uuid REFERENCES e5.task, day date NOT NULL,
  hidden boolean NOT NULL, PRIMARY KEY(manager,task_id,day)
);
CREATE TABLE e5.edge (
  id uuid PRIMARY KEY, kind text NOT NULL CHECK(kind IN ('depends','related')),
  source_kind text NOT NULL, source_id uuid NOT NULL, target_kind text NOT NULL, target_id uuid NOT NULL,
  condition text NOT NULL, basis text NOT NULL, resolved boolean NOT NULL DEFAULT false, proof text,
  CHECK(source_kind<>target_kind OR source_id<>target_id),
  CHECK(NOT resolved OR proof IS NOT NULL),
  UNIQUE(source_kind,source_id,target_kind,target_id,kind,condition)
);
CREATE INDEX edge_back ON e5.edge(target_kind,target_id);
CREATE TABLE e5.wait (
  id uuid PRIMARY KEY, project_id uuid REFERENCES public.hermes_ext_projects, task_id uuid REFERENCES e5.task,
  party text NOT NULL, subject text NOT NULL, transferred_at timestamptz,
  promised_at timestamptz, check_at timestamptz, method text, attempts int NOT NULL DEFAULT 0,
  policy jsonb NOT NULL DEFAULT '{}', received text, remaining text,
  state text NOT NULL CHECK(state IN ('open','partial','received','cancelled')),
  basis text NOT NULL, changed_at timestamptz NOT NULL DEFAULT now(),
  CHECK(num_nonnulls(project_id,task_id)=1)
);
CREATE INDEX open_waits ON e5.wait(task_id,project_id,state);
CREATE TABLE e5.result (
  task_id uuid REFERENCES e5.task, version int CHECK(version>0), author uuid REFERENCES e5.writer NOT NULL,
  via_hermes boolean NOT NULL, summary text NOT NULL, evidence jsonb NOT NULL, limitations text,
  criteria jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(task_id,version)
);
ALTER TABLE e5.task ADD FOREIGN KEY(id,current_result) REFERENCES e5.result(task_id,version);
CREATE TABLE e5.verdict (
  task_id uuid, version int, manager uuid NOT NULL REFERENCES e5.writer, basis text NOT NULL,
  action text NOT NULL CHECK(action IN ('accept','return','supersede')),
  reviewer uuid GENERATED ALWAYS AS (CASE WHEN action<>'supersede' THEN manager END) STORED REFERENCES e5.manager,
  decided_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(task_id,version),
  FOREIGN KEY(task_id,version) REFERENCES e5.result
);
CREATE TABLE e5.decision (
  id uuid PRIMARY KEY, project_id uuid REFERENCES public.hermes_ext_projects, task_id uuid REFERENCES e5.task,
  kind text NOT NULL, body text NOT NULL, basis text NOT NULL, refers_to uuid REFERENCES e5.decision,
  author uuid NOT NULL REFERENCES e5.writer, at_time timestamptz NOT NULL DEFAULT now(),
  CHECK(num_nonnulls(project_id,task_id)=1)
);
CREATE TABLE e5.binding (
  conversation_id uuid PRIMARY KEY, project_id uuid REFERENCES public.hermes_ext_projects,
  rev bigint NOT NULL, manager uuid NOT NULL REFERENCES e5.writer, changed_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE e5.edition (
   document_id uuid PRIMARY KEY REFERENCES e5.decision, project_id uuid NOT NULL REFERENCES public.hermes_ext_projects,
   format text NOT NULL, version bigint NOT NULL CHECK(version>0), source_revision bigint NOT NULL,
   decision_ids uuid[] NOT NULL, UNIQUE(project_id,format,version)
);
CREATE TABLE e5.receipt (
  id uuid PRIMARY KEY, manager uuid NOT NULL REFERENCES e5.writer, op text NOT NULL, key text NOT NULL,
  digest text NOT NULL, source_key text, answer jsonb NOT NULL,
  UNIQUE(manager,op,key), UNIQUE(source_key)
);
CREATE TABLE e5.event (
  seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  id uuid UNIQUE NOT NULL REFERENCES e5.receipt DEFERRABLE INITIALLY DEFERRED,
  manager uuid NOT NULL REFERENCES e5.writer, op text NOT NULL, at_time timestamptz NOT NULL DEFAULT clock_timestamp(),
  subject uuid NOT NULL, affected uuid[] NOT NULL, before_value jsonb, after_value jsonb,
  source jsonb NOT NULL, basis text NOT NULL
);
CREATE INDEX by_subject ON e5.event(subject,seq DESC);
CREATE INDEX by_affected ON e5.event USING gin(affected);
-- Read-through view: no registration on read. Caller applies source ACLs before count/pagination.
CREATE VIEW e5.material WITH (security_invoker=true) AS
 SELECT 'project'::text AS target_kind,d.project_id::text AS target_id,c.occurrence_id,'017'::text AS route
 FROM public.hermes_ext_project_documents d JOIN public.bot_documents b USING(document_id)
 JOIN public.hermes_ext_file_catalog c ON c.source_kind='telegram_bot'
 AND c.source_ref=d.document_id::text||':'||b.current_version::text
 UNION ALL
 SELECT l.target_kind,l.target_id,l.occurrence_id,'R33' FROM public.hermes_ext_file_links l
 WHERE l.target_kind IN ('project','task') AND l.relation IN ('confirmed','attached','evidence');
CREATE VIEW e5.projects WITH (security_invoker=true) AS
 SELECT p.project_id AS id,p.name,p.name_key,coalesce(x.rev,0) rev,x.kind,coalesce(x.state,'unknown') state,
 coalesce(x.archived,false) archived,coalesce(x.data,'{}'::jsonb) data,x.checked_at,x.changed_at
 FROM public.hermes_ext_projects p LEFT JOIN e5.profile x USING(project_id);
GRANT USAGE ON SCHEMA e5 TO hermes;
GRANT SELECT ON ALL TABLES IN SCHEMA e5 TO hermes;
GRANT INSERT ON e5.receipt,e5.event,e5.verdict,e5.result,e5.decision,e5.edition,e5.alias,e5.person_identity,e5.direction TO hermes;
GRANT INSERT,UPDATE ON e5.profile,e5.direction_link,e5.part,e5.person,e5.role,e5.task,e5.series,
 e5.task_project,e5.assignment,e5.plan,e5.edge,e5.wait,e5.binding TO hermes;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA e5 TO hermes;

-- Owner-only receipts for identity changes and source refreshes. Do not grant
-- application roles access to the metadata of other people's sign-in flows.
CREATE TABLE e5.web_transition (
  epoch uuid PRIMARY KEY, account text NOT NULL, actor text NOT NULL,
  previous_writer uuid NOT NULL REFERENCES e5.writer, new_writer uuid REFERENCES e5.writer,
  suspended timestamptz NOT NULL DEFAULT clock_timestamp(), reauthenticated timestamptz,
  previous_generation text, receipt_count bigint, receipt_digest text, proof_digest text
);
CREATE INDEX web_pair ON e5.web_transition(account,actor,suspended);
CREATE TABLE e5.authority_stamp (
  source_kind text NOT NULL, account_ref text, nonce uuid NOT NULL,
  revoked_at timestamptz NOT NULL, refreshed_at timestamptz, expires_at timestamptz,
  grant_count bigint NOT NULL DEFAULT 0, proof_digest text,
  UNIQUE NULLS NOT DISTINCT (source_kind,account_ref)
);
REVOKE ALL ON e5.web_transition,e5.authority_stamp FROM PUBLIC,hermes;
CREATE INDEX grant_partition ON e5.source_scope(source_kind,account_ref);

CREATE FUNCTION e5.rotate_pair() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog,pg_temp AS $rotate$
DECLARE
  removed boolean := false;
  prior uuid;
BEGIN
  IF TG_OP='UPDATE' AND
    (NEW.channel,NEW.account,NEW.actor,NEW.manager,NEW.provisional)
    IS NOT DISTINCT FROM (OLD.channel,OLD.account,OLD.actor,OLD.manager,OLD.provisional) THEN
    RETURN NEW;
  END IF;
  IF TG_OP <> 'INSERT' THEN
    DELETE FROM e5.source_scope WHERE (channel,account,actor)=(OLD.channel,OLD.account,OLD.actor);
    removed := FOUND;
    IF OLD.channel='workspace_web' THEN
      INSERT INTO e5.web_transition(epoch,account,actor,previous_writer)
        VALUES(gen_random_uuid(),OLD.account,OLD.actor,OLD.manager);
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
  END IF;
  NEW.auth_epoch := gen_random_uuid();
  NEW.generation_hash := NULL;
  IF NEW.channel='workspace_web' THEN
    SELECT previous_writer INTO prior FROM e5.web_transition
     WHERE account=NEW.account AND actor=NEW.actor ORDER BY suspended DESC LIMIT 1;
    -- This also covers DELETE followed by INSERT. An initial configuration
    -- edit before any credentials or business events exist is not a login.
    IF prior IS NOT NULL OR (TG_OP='UPDATE' AND
       (removed OR OLD.manager<>NEW.manager OR OLD.channel<>NEW.channel OR OLD.pending_auth OR
        OLD.generation_hash IS NOT NULL OR EXISTS (SELECT 1 FROM e5.receipt WHERE manager=OLD.manager))) THEN
      NEW.pending_auth := true;
      INSERT INTO e5.web_transition(epoch,account,actor,previous_writer,new_writer)
        VALUES(NEW.auth_epoch,NEW.account,NEW.actor,coalesce(prior,OLD.manager),NEW.manager);
    END IF;
  END IF;
  RETURN NEW;
END $rotate$;
REVOKE ALL ON FUNCTION e5.rotate_pair() FROM PUBLIC;
CREATE TRIGGER rotate_pair BEFORE INSERT OR DELETE OR UPDATE ON e5.identity
  FOR EACH ROW EXECUTE FUNCTION e5.rotate_pair();

CREATE FUNCTION e5.revoke_disabled() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog,pg_temp AS $disabled$
BEGIN
  IF OLD.enabled AND NOT NEW.enabled THEN
    DELETE FROM e5.source_scope s USING e5.identity i
     WHERE i.manager=OLD.id AND (i.channel,i.account,i.actor)=(s.channel,s.account,s.actor);
    UPDATE e5.identity SET auth_epoch=gen_random_uuid() WHERE manager=OLD.id AND NOT pending_auth;
  END IF;
  RETURN NEW;
END $disabled$;
REVOKE ALL ON FUNCTION e5.revoke_disabled() FROM PUBLIC;
CREATE TRIGGER revoke_manager AFTER UPDATE OF enabled ON e5.manager
  FOR EACH ROW EXECUTE FUNCTION e5.revoke_disabled();
CREATE TRIGGER revoke_writer AFTER UPDATE OF enabled ON e5.writer
  FOR EACH ROW EXECUTE FUNCTION e5.revoke_disabled();

CREATE FUNCTION e5.pin_grant() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog,pg_temp AS $pin$
DECLARE
  current_epoch uuid;
  current_sha text;
  current_status text;
  current_route jsonb;
BEGIN
  -- Expiration cannot be held up by a disappeared original or revoked source.
  IF TG_OP='UPDATE' AND NEW.valid_until<=clock_timestamp() THEN
    NEW.grant_epoch := gen_random_uuid();
    RETURN NEW;
  END IF;
  SELECT i.auth_epoch INTO STRICT current_epoch
    FROM e5.identity i JOIN e5.writer w ON w.id=i.manager LEFT JOIN e5.manager m ON m.id=w.manager
   WHERE (i.channel,i.account,i.actor)=(NEW.channel,NEW.account,NEW.actor)
     AND w.enabled AND (m.enabled OR w.provisional) AND NOT i.pending_auth FOR SHARE OF i;
  SELECT c.sha256,c.source_status,
    jsonb_build_array(c.actor_kind,c.actor_id,c.conversation_ref,c.message_ref,c.thread_ref)
    INTO STRICT current_sha,current_status,current_route
    FROM public.hermes_ext_file_catalog c WHERE c.occurrence_id=NEW.occurrence_id
     AND c.source_kind=NEW.source_kind AND c.source_ref=NEW.source_ref
     AND c.account_ref IS NOT DISTINCT FROM NEW.account_ref;
  IF (NEW.writer_epoch IS NOT NULL AND NEW.writer_epoch<>current_epoch)
     OR (NEW.pinned_route IS NOT NULL AND NEW.pinned_route IS DISTINCT FROM current_route)
     OR (NEW.pinned_status IS NOT NULL AND
        (NEW.pinned_status,NEW.pinned_sha) IS DISTINCT FROM (current_status,current_sha))
     THEN RAISE EXCEPTION 'authority changed' USING ERRCODE='23514'; END IF;
  NEW.writer_epoch := current_epoch;
  NEW.pinned_status := current_status;
  NEW.pinned_route := current_route;
  NEW.pinned_sha := current_sha;
  NEW.grant_epoch := gen_random_uuid();
  RETURN NEW;
END $pin$;
REVOKE ALL ON FUNCTION e5.pin_grant() FROM PUBLIC;
CREATE TRIGGER pin_grant BEFORE INSERT OR UPDATE ON e5.source_scope
  FOR EACH ROW EXECUTE FUNCTION e5.pin_grant();
