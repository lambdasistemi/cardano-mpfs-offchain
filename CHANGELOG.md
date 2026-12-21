# Changelog

## [0.2.2](https://github.com/lambdasistemi/cardano-mpfs-offchain/compare/v0.2.1...v0.2.2) (2026-12-21)


### Features

* **#378:** bump onchain to staking-script release, wire cfgStakeScript ([979a145](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/979a145db12d8985f31a2a59632e274cddb8a677))
* **cage:** reactor update op ([048fd51](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/048fd51f5acf5eb32f250271d27791c0279c7c7a))
* **http:** enable CORS for browser clients ([c312102](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/c312102068cf17b376984750269f6761b945203f))
* **verify:** expose read-side reactor ops ([e8928d9](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/e8928d98f1315f0aa849961e8826ace10c293a62))
* **wasm:** expose neutral csmt verifier wasm ([30474ab](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/30474abe15f30363668a14e08dfc801b17b2c8c2))


### Bug Fixes

* **#378:** correct Arbitrary OnChainTokenState field order; update dep graph ([4e4866b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/4e4866b2177cf733fa16b8df9c167f1fb9858124))
* **#378:** fix test failures after onchain staking-script bump ([0de4919](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/0de4919944adfabe9c760099de8059e30219bc40))
* apply previousPolicies in cli and e2e boot configs ([edaa6f4](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/edaa6f452c0cf0af6dfc0e22e6b82298a075479d))
* apply previousPolicies to state script hashing ([f1700ed](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f1700ed5fbded2846adcd98e359703159a4433be))
* drop indexer poll, fixed delay after node confirmation ([f54accc](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f54acccb773d1e2095adc6c29789bcd4dfa2e11b))
* **e2e:** register cage staking credential before update/end txs ([57c6386](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/57c63860d07d89dcf984aa0b248b6600b6d478ed))
* **e2e:** wait for cert tx indexing via awaitUtxo instead of fixed delay ([f9da51e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f9da51ea4a68e153e58fb809f7212e44b9f37a65))
* **e2e:** wallet-side boot and cert tx handling for followerEnabled=False ([552e18d](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/552e18db745cd75b15197c60f2adb78e29cb3217))
* **n2c:** use runNodeClientFull (NodeToClientV_23) for ChainSync ([2490611](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/24906112267cb9a9dfa03b30c5432c5b98985190))
* poll indexer until cert tx block is processed before returning ([9c6ebb2](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/9c6ebb29754c20450c60a71aeddba048b115a461))
* two-phase wait — node confirmation then indexer sync ([c1d37b6](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/c1d37b6197b4c9d4c7568542909de8499981beff))
* use when instead of if/else to satisfy hlint ([750f17e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/750f17e9572d15a6559a380ed9a4df35bca0a313))

## [0.2.1](https://github.com/lambdasistemi/cardano-mpfs-offchain/compare/v0.2.0...v0.2.1) (2026-06-12)


### Features

* **spa:** decode witnessed tx_out via reactor ([fbd8b3f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/fbd8b3feee87ec3b68a6ca45fd65ef24038d1195)), closes [#345](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/345)


### Bug Fixes

* **indexer:** resume chain-sync at the tip, prune by k blocks ([cc6830e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/cc6830ebfa7bd8e24c9f054cdb7b4bbbb14a555b)), closes [#355](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/355)

## [0.2.0](https://github.com/lambdasistemi/cardano-mpfs-offchain/compare/v0.1.1...v0.2.0) (2026-06-11)


### ⚠ BREAKING CHANGES

* **api:** remove verified read projections

### Features

* **submit:** reject non-MPFS transactions ([2eb5989](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/2eb598912d08e5304179f7034c80486730084147)), closes [#343](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/343)


### Bug Fixes

* **submit:** admit spend-only MPFS operations ([6b0a722](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6b0a7223d59d584b40a1359f4d6abbe73d1944ec)), closes [#343](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/343)


### Code Refactoring

* **api:** remove verified read projections ([44aeed6](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/44aeed6471c00a12df5a266660047903f5854979)), closes [#342](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/342)

## [0.1.1](https://github.com/lambdasistemi/cardano-mpfs-offchain/compare/v0.1.0...v0.1.1) (2026-06-10)


### Features

* **247:** add TrieRawValues column + fail-loud schema-migration startup check ([a887fa4](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a887fa4a80a0a5015ca390231db7120a63cded23))
* **247:** add verifyFactPresent/AbsentFacts + e2e verifier round-trip ([6580b70](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6580b703f7214433f90258e13f7a27f3f99b52e0))
* **247:** route Persistent trie insert/delete/lookup through TrieRawValues ([60c70c2](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/60c70c29c1dee5c49a4297ed80837098e0db236d))
* **247:** route Pure trie insert/delete/lookup through raw-value mirror ([b0ab605](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/b0ab605daf32ab4ad9fc4d59b470adf853ca0973))
* **258:** validate-ahead — clear node-clients blocker via cage@457c1cb + cardano-tx-tools [WIP] ([a6672fc](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a6672fc63589093d6eb13364d992860cb71605b6))
* **258:** WASM build scaffold for cardano-mpfs-verify [WIP] ([da34e94](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/da34e94f4b1d247cd9133cf87b41dc11592f7613))
* **266:** add request-update facts pivot ([2b82917](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/2b82917b4d599abb9c3b15e03c13619fcccd101c))
* **267:** add POST /facts/retract handler and RetractFacts wire type ([09b7c8f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/09b7c8f3c7e5cae8539fe5daa13969844088f0b9))
* **267:** add retractCageTx and legacy retract CBOR vector ([689f1b3](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/689f1b3d65506cc6e18db25c9f05548fe1a397bc))
* **267:** add verifyRetractFacts and VerifiedRetractFacts ([a6ee21b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a6ee21b7ac09a1ac6215a1321b4cc79a624317e9))
* **267:** remove legacy /tx/retract route and extend gate ([d707b19](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/d707b192247e6c287592b479e6984addeb2c11ce))
* **298:** DB-style one-page tokens+facts SPA + server token_id ([c0ed0e7](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/c0ed0e76eb365379f42ec2d2054a14f17a082b4f))
* **298:** preprod SPA e2e (moog-funded, CIP-1852 signer) ([6fe4f44](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6fe4f44ed24a0b90dc67a8d545d9d52c0e0340ec))
* **298:** SPA polish v2 — theme switcher, discoverability, my-tokens filter ([abfcddf](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/abfcddf3961009f3b6877b507f5b5896f6f548fc))
* **305:** add GET /tokens/:id/facts enumerate endpoint ([d332eb1](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/d332eb174d95eedeeb67168822ba80cb9d66cb0e))
* **305:** make GET /tokens proof-bearing with completeness witness ([1caa794](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/1caa794fb4053168f51b4f1c182317637d703a65))
* **305:** persist original fact key and add Trie.enumerate ([7772823](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/7772823e9d63f00832d84ea5099d3ffe5dccc763))
* add CageReject indexer event + preprod scripts ([#183](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/183)) ([85031c3](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/85031c3f63bcefb63acf383ada1f9e96a03be96e))
* add cardano-mpfs-cage as flake input via onchain follows ([c0b2050](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/c0b2050543ad4260c9b2ec125daef0fb823389c5)), closes [#129](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/129)
* add cardano-mpfs-client verifier package ([599dc2e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/599dc2ec7c7b6eb58140c45b7b1b66d16d0b13a1))
* add composed Backend.Init for cage + UTxO ([3218a03](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/3218a03ea7f83cb0107a86a87c2e5476532a7c9c))
* add ComposedInv type and composed rollback column ([6bb082e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6bb082e66a179dddb26d95767104a0cdc6848c07))
* add GET /status endpoint with Servant HTTP layer ([5bc7030](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/5bc703018293a2a455c84752d5b4565e3764f3b1))
* add GET /tokens endpoint ([40712a4](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/40712a48cb09c030e004a9eef9949d287c37e732))
* add GET /tokens/:id endpoint ([de5f532](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/de5f53273f57efca202ce88a1c943320047b9816))
* add GET /tx/:txId blocking confirmation endpoint ([5ecc117](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/5ecc117d2c7a1a61be138697c53f33d474ddbe08))
* add mpfs-devnet-server executable ([5a9891c](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/5a9891ceacad8cbbc189a74b153c3cb2127b2505)), closes [#122](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/122)
* add mpfs-inspect-db executable ([#151](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/151)) ([ec7a429](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/ec7a42931e02ac523b006b2d0c36e0fd1287810d))
* add mpfs-serve executable and Nix docker image ([deef00a](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/deef00aad34a7e714757611326033e13e2cdec4d)), closes [#136](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/136)
* add mpfs-tx-vectors executable for CBOR test vectors ([cbd3ae2](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/cbd3ae2220c3f8569a5ab9bb9f0e66cd0d6b6049)), closes [#148](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/148)
* add posixMsToSlot/posixMsCeilSlot to mpfs Provider ([eef09ee](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/eef09ee33e1d50f1bf71092d5552499881cd7a14))
* add POST /tx/* transaction endpoints ([89bdcbb](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/89bdcbb52abee96b7e2f0f5ddc91256c3c9dd05e))
* add proof-bearing read response types ([d144e89](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/d144e89217a1fa7bb389717a415a404715c1edc3))
* add request-update and reject API endpoints ([#183](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/183)) ([40913ff](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/40913ffec0e4fe77388cd0b6e88f7c5ee942db2c))
* add Swagger/OpenAPI documentation for HTTP API ([43fb3e7](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/43fb3e7f3d954a293612bd22578cb3e7c8657099))
* add token query endpoints (root, facts, proofs, requests) ([576cb7d](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/576cb7df977b28d187806f0fe50c6bb544dc5c1e))
* add verification snapshot types and expose utxo root in status ([4d81514](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/4d81514b64542311870930f5ed9ed55f33abc1e6))
* add verifyTokenFacts completeness verifier ([ac5f584](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/ac5f58406fc8426306f8ed642ca3cd83eb6862f2))
* add verifyTokenState read-side verifier ([6fc7d2b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6fc7d2be9db3a472c044ea5f034a6c27e9348af2))
* **api:** add post-split UTxO types ([49fe24a](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/49fe24aa2fa4fc6c81080f90a01119c37230b62d))
* **api:** request-set completeness witness on /tokens/:id/requests ([3713ce1](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/3713ce12f7cc753ff30fe953b5288d85ee286551))
* **api:** UnsignedTxResponse for proof-bearing writes ([e839317](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/e83931770375f19b4b3bc26ec8754281720fa68b))
* **boot:** atomic indexer read for POST /tx/boot — drop queryUTxOs from build path ([af94c41](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/af94c416f6197484fcd3b50643f953c0b364d694))
* **boot:** emit UnsignedTxResponse from POST /tx/boot ([5d4af99](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/5d4af99feeff2776eb191f9d5f76e681da7a2fe7))
* **cage:** mpfs-cage-reactor runCageEnvelope (boot+assemble) ([bde3da9](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/bde3da96c0a907b8df6aa77d572f93ebbc76b01d))
* **cage:** reactor end op ([7b83edd](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/7b83eddd519392b844cb7ad0d87815784cb0b463))
* **cage:** reactor reject op ([db66b8f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/db66b8f3880e8dfbf32d0b832aa799e37f0c320b))
* **cage:** reactor request-delete op ([daf3b8e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/daf3b8ee12914e1ba518e4ecf7d802ef6f443b0c))
* **cage:** reactor request-insert op ([6dbd214](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6dbd214c9beeaa58253444fbadb4bf7f67b4a607))
* **cage:** reactor request-update op ([69e002a](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/69e002ab466b95aac2a5d0e72a6e9a52f9a85b69))
* **cage:** reactor retract op ([b34dd2f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/b34dd2ff54af587cf60df77fc2a66afd1fc76381))
* Cardano.MPFS.Client.{Bundle,Verify} pure-Haskell response contracts ([36fb51b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/36fb51bf0a25fc37835d8676b8463b13920cb64a))
* **cli:** Bech32 .skey loading and local tx signing ([7a371d4](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/7a371d47151c6e9b66303dba580d0ce18db7c1dc))
* **client:** add boot cage transaction builder ([ea20219](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/ea202196e190a78346b2de092138d87b2e60e1ba))
* **client:** add boot facts verifier ([bdb50f3](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/bdb50f37cb2ce255f75321891e9093700fc2d5c3))
* **client:** add Client.Verify.DSL for tutorial-shaped assertions ([750ecd0](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/750ecd079ecaa2838e305def460123e008e61890))
* **client:** add serializeCageTx for submission-ready CBOR ([93d0303](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/93d03034073f954b93b82e5a39f49ac6a7ad89ba))
* **client:** bind mint and state outputs ([e11340b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/e11340b4656b23387e0a6add8ab507bc9c49dab7))
* **client:** bind proof roles to tx inputs ([9d74e68](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/9d74e685277017abe522bb029fff063e62bf6fe1))
* **client:** bind tx redeemers to proof roles ([04aa657](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/04aa6570af36da282a88a0887904d6df5d0f0e5a))
* **client:** build end cage transaction ([7f03fc8](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/7f03fc8a50d2118883ef6b2c4f6db4f9ec264bef))
* **client:** cross-target reactor dispatch over the verifier family ([aff634c](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/aff634ceb0451710732e9c0cb384da65af04e235))
* **client:** derive typed HTTP wrappers from shared API ([1e5402f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/1e5402fab7514328e8f2502e23549689a8bcc941))
* **client:** honest-fixture + forgery corpus unit coverage ([49a0a2e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/49a0a2e1cac018dfe6d88e85b5501fa60b73b3e4))
* **client:** migrate boot HTTP transport to facts ([8f3bebd](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/8f3bebda154512f0165e03a2773ea09b3350392e))
* **client:** path-based forgery DSL for E2E tutorial scenarios ([6a720ad](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6a720ad28592971fea6b4c3addb7351ad56a084c))
* **client:** rewire bootTx to UnsignedTxResponse with TrustedRoot ([8429f78](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/8429f785b85ff31fd3de6e1e8d655475e040399c))
* **client:** scaffold post-split verifier modules ([3fa0a56](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/3fa0a5635bf33579f32d5447b54cc6799f024951))
* **client:** TrustedRoot, Blueprint, US1 VerifyError vocabulary ([8429f65](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/8429f65478dd2418315f6db98f6161b565e66dc2))
* **client:** verify end facts ([3e66e31](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/3e66e316b2e03cf533ebce3ec7ea6336cbb27de3))
* **client:** verifyUnsignedTxResponse against externally-supplied root ([0e49bcc](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/0e49bcc3b8eba62a33f381f36602cb3852329674))
* **client:** wire cryptographic CSMT + MPF replay into Client.Verify ([f66f87c](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f66f87c0c8f4d0e5ca8b959cd1468c83a259fc59))
* **cli:** mpfs-cli package skeleton + arg parsing ([72994b8](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/72994b86b40ebedb0a02787124fb98196e577f7b))
* **cli:** ship mpfs-cli release artifacts ([b6fd786](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/b6fd786980cbddd00b71c9c254d42d1187582c7b))
* **cli:** submission glue and read-only token/fact commands ([c76523f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/c76523f64c27c9969ef6b48a624b1798053d9a64))
* **cli:** support owner processing and verified queries ([5877ae3](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/5877ae384dd7742e57f1d32de7dccd5c65e7d46b)), closes [#321](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/321)
* **cli:** wire register-token to Workflows.registerToken ([41b5087](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/41b508740210d288179c789f970c8fa04cf7661a))
* **cli:** wire remaining six write commands to workflows ([0adb394](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/0adb394abd9989d8cb116edfc65e667ff59d0a55))
* **cli:** workflows transport adapter + trusted-root resolution ([f4db2a6](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f4db2a66816647e0b37fa7a7e2d150ef67b93c3a))
* **context:** AtomicCageReader scaffolding (types + Context field + AppConfig override) ([db5bfd5](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/db5bfd5c4c9f97723b243cd8ea18d4e5531d5e95))
* **e2e:** rewire boot proof test to UnsignedTxResponse + TrustedRoot ([15467e2](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/15467e2dfcf868a4a0cbf53353dc3824c6f35205))
* emit BlockInfoEvent, ChainTipEvent, SyncPhaseEvent ([891bd43](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/891bd435138ee629c51d20e1e2feb72143e41441))
* **end:** remove legacy end route ([d024f64](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/d024f6441f34113d0a37d507be016767e4bb15db))
* expose CSMT UTxO resolution, proof, and root via HTTP ([19eeb72](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/19eeb725dcbe1285e48d80aba522e5d85341c75f)), closes [#117](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/117)
* extract computeRefund + property tests ([6925c15](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6925c1548d94c02e2b525194d808cbacd09633ac))
* fair fee model with TxBuild DSL ([#188](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/188)) ([07905d7](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/07905d7bdfadaf998ef24f1bc8327c226a08ee0f))
* implement rejectRequestsImpl for Phase 3 cleanup ([#183](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/183)) ([4cbb76d](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/4cbb76d53241af414e56986f7b0c07751f545f90))
* implement UTxO resolver for spend-based event detection ([e38855e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/e38855e29958b61e9c66b3aff1ed6ec824c80a3a)), closes [#65](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/65)
* inline genesis UTxO bootstrap from genesis files ([d149eab](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/d149eab1e3b7639d03c20874762c2407cd6a0bc4)), closes [#113](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/113)
* integrate CSMT metrics pipeline and /metrics endpoint ([430eb74](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/430eb74549f6fe024161dd92b4d53abd67c8236a)), closes [#141](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/141)
* integrate mts:rollbacks into cage indexer ([463258b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/463258bba84771e978c532e39cda1a6f82cd4426)), closes [#99](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/99)
* integrate SplitMode for KVOnly/Full two-phase CSMT bootstrap ([04c61ba](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/04c61ba5cf3ce3eef3c9a0583e938bb765ce8f3d))
* **lean:** add Phase4.Verify replay state machine + preservation theorems ([f56d734](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f56d734a909377ebfe0f9a613c36fec7863f2199))
* **lean:** inputs-only replay state machine for boot ([bfeb947](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/bfeb947bb95f8f83f270e32ffb14e84598440ddf))
* **lean:** post-split proof redesign state machine (Phase 4) ([6a1c904](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6a1c90442f6943a112427146f864125e36ed97b8))
* **mpfs-spa:** bootstrap PureScript + Material UI browser SPA ([7a320e3](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/7a320e3a22a306e59fea3312437c3bc8086ed563))
* **mpfs-spa:** bootstrap PureScript + Material UI browser SPA ([9dcd186](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/9dcd186b6332cb2ac86db7217750c337ae926437))
* **mpfs-spa:** CageHelpers boundary + mock implementation ([f2c909f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f2c909f1ff9f8322fb5fcd8a75c3fb155ca9e7a9))
* **mpfs-spa:** CIP-30 wallet connector ([cba5a47](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/cba5a47aeb07a4c6009f7d850b5b426940708433))
* **mpfs-spa:** four Material-styled tabs wired to CageHelpers ([0ce57c4](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/0ce57c48d342cf7ab2e75344a7ddc045288b64bc))
* **mpfs-spa:** HTTP client for tokens/facts/requests/submit ([1cf91ca](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/1cf91ca06569fa5913d7c1feddb4dc6fafd359ea))
* **mpfs-spa:** wasm CageHelpers.deleteFact ([47c511b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/47c511b3c6841cece135515e1c674cdd69757401))
* **mpfs-spa:** wasm CageHelpers.endCage ([5ee4344](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/5ee4344da1a00aa4ca6e0385384a2ca9e952c21b))
* **mpfs-spa:** wasm CageHelpers.insertFact ([6acff2b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6acff2bce5185fa407a3fcdffcc4dc8e37edd3b3))
* **mpfs-spa:** wasm CageHelpers.rejectExpired ([9d75b43](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/9d75b4321b968f4f144c2be4e0fa61b61b8f8031))
* **mpfs-spa:** wasm CageHelpers.retractRequest ([d4a2907](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/d4a2907b9d755100f29a3509b4a0f042df4431ee))
* **mpfs-spa:** wasm CageHelpers.updateFact ([723f522](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/723f5224f61b910fe3622693cb8330557b95cf16))
* **mpfs-spa:** wasm-backed CageHelpers.registerToken + reactor bridge ([ab65d31](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/ab65d319f4f0916d61aadfaba8641d16daf58622))
* one block = one DB transaction (issue [#93](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/93)) ([715831c](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/715831caaa5cedb4f838760ba036dc1b7b7a7e5a))
* per-endpoint proof envelopes for boot/request/retract/reject/end ([a8f690c](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a8f690c2d285af7276314fa2ae6fe1f571ff4af8))
* persist trie registry in RocksDB trie-meta column family ([609a54e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/609a54eb6dbbbed372a4c8a0bd47968d3fb26eb8)), closes [#55](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/55)
* proof-bearing GET /tokens/:id ([4fb706f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/4fb706fdcce0f14c73db6d450966f0ede235e02f))
* proof-bearing GET /tokens/:id/facts/:key and /proofs/:key ([6711e46](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6711e46c9347cc0d1d3bc760a532d058f63a43c6))
* proof-bearing GET /tokens/:id/requests ([02dd417](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/02dd417aa8a0d4fb711bf9f07342a2aec931b537))
* proof-bearing UnsignedTxBundle from TxBuilder ([a8f37f3](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a8f37f3a4b5a3ed296edff9604e5d7e2e428ec3e)), closes [#212](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/212)
* read network params from shelley-genesis.json ([60cfad8](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/60cfad8ca1a8f2f23e9f5a049501f9ed91f6c658)), closes [#112](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/112)
* **reject:** add POST /facts/reject and remove /tx/reject ([b54334e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/b54334e4c0c4202adc0b3ebdbf17189d615c7e16))
* **reject:** add rejectCageTx wallet-side builder ([b419d43](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/b419d4360a0037cb4ecc3296564841f4d01269ac))
* **reject:** add RejectFacts wire type and server helpers ([40a6dfa](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/40a6dfa85840f913eeeb30f6a70e2505f90854e0))
* **reject:** add verifyRejectFacts and DSL runner ([e63653b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/e63653b12f4ae9e91ab7553e03d0d24f017b8d3a))
* replace nullTracer with structured logging ([ba95096](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/ba950965e30948670d17b87f4af4a24ccadfc92d)), closes [#68](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/68)
* **request-delete:** pivot delete requests to facts ([82baf33](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/82baf335b8c98121ce1d304c47db58e10aabda61))
* **request-insert:** pivot insert requests to facts ([26ef44d](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/26ef44d3b8e6b4bf2e0a52399fed3d4f1dd7f45e))
* **server:** hard-swap boot facts endpoint ([c4fb8ac](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/c4fb8aca6401d9f709e7f26003d1d362152abbc1))
* **server:** serve end facts ([e64fdb1](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/e64fdb1d975e0bc77e35121fe28275ec034c29e6))
* **spa:** split facts and selectable requests ([fd38a5e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/fd38a5ed407a6fdfdd322a2df6267ec78df20699))
* **submit:** add POST /submit and remove /tx/submit ([6c596f5](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6c596f5224e163a31f18840940ad6aea3cf51832))
* trace journal replay events ([a278d4f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a278d4fd7358be10b47ddac3fe7d7f813050fe68))
* **update:** add update cage helper ([dbdd657](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/dbdd6575885abf8225c6edf28cbfa88ee9f982fa))
* **update:** add update facts route ([55db140](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/55db1405fa20494d65d1e2809211f31fa535169f))
* **update:** add update facts wire reads ([836e72a](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/836e72adc8dd4d6c2feb678712ad6e81599f6d59))
* **update:** add validity slot fact ([d78b70e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/d78b70eb41e110c293b4c11ca52cfe675cb4e3a9))
* **update:** verify update facts ([a817375](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a8173753c0797bf297f7b20bc7b38f1e0ddba885))
* use cardano-node-clients devnet-genesis flake input ([ae269fb](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/ae269fbd149b94075fb706b94be624f0bbaa768c)), closes [#133](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/133)
* use Ops GADT from MTS via mkCSMTKVOnlyOps ([fad66ef](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/fad66ef01c8c981e579de756f93a74b9eb9abed7))
* **verify-dsl:** port forgery DSL to UpdateFacts shape ([6ec62e6](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6ec62e6591cf5be2e2ce4c91524a92fd7368389f))
* **verify:** restore verifyTokenRequests + request-set completeness witness ([e483c50](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/e483c500195e77646ed9e2f11c0b090ec96d382e))
* **verify:** verifyTokenRequests — request-set completeness verifier ([c9aac0d](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/c9aac0d78c31a56111c2682596af5ae9611f8525))
* **wasm:** cross-compile MPFS verifier + cage closure to wasm32 ([#258](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/258)) ([c664233](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/c664233d885b5943267e3cd1871c5f3bba803ff2))
* wire evaluateTx and replace hardcoded ExUnits ([fc83922](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/fc83922bf1181c633af43ed6c0b2b1a24862fa4c)), closes [#70](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/70) [#51](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/51)
* wire metrics pipeline into application ([155023c](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/155023cb155d4aa6a99c0aea73a8dcd7a97e5c19))
* wire rollback store into checkpoint API ([39b8936](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/39b8936d9529d4ba52a3f66af92c69b0c8486d0c))
* **workflows:** add applyRequests oracle update workflow ([9fbd2ef](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/9fbd2efa9cbbbd5048279f52be28db3df08a49b0))
* **workflows:** add cardano-mpfs-workflows package with registerToken ([1234368](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/123436880978161b09f84a9a091bc82d40d9f468))
* **workflows:** add endCage workflow ([96fa188](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/96fa1881581c33e3d9c1674692b4b7ca026e1480))
* **workflows:** add insertFact, updateFact, deleteFact request workflows ([4c5a92a](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/4c5a92a920abedf7c0b7e4c39d05ada4badbb06a))
* **workflows:** add retractRequest and rejectExpired workflows ([372bba1](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/372bba16c0dfdc0ff1458bffc7fdcf961f9c9750))


### Bug Fixes

* **247:** close root/proof disagreement at MPFStandalone persistent lookup + regression test ([a88f7a5](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a88f7a5e772628d84ec671e3214ba64b564d40a1))
* **247:** serve MPF exclusion proofs at /tokens/:id/proofs/:key for absent keys + regression test ([bf9ad82](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/bf9ad82579a9a588e9224600e13b75a62734ab0f))
* **267:** boot+end collateral underflow on facts matrix ([f4568dd](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f4568ddd1d3e4b9cd7da9d2baa35bbef0baa48dc))
* **267:** retract collateral underflow + drop /tx/retract from ProofsSpec ([0fc7aa7](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/0fc7aa7cee105c2ab2c4aaf2e4a1e1239ae1bbd1))
* **298:** 16KiB request fee envelope + UX finalize + full preprod e2e ([1a5ebb3](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/1a5ebb31aafdcf6ffb6f4b256bf97ad63bcabf81))
* **305:** decode TokensResponse in e2e tokenCount helpers ([6a01505](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6a015057274fe8eabc93a66aba8634850495d98c))
* adapt CageSpec to CageConfig without slot/time fields ([08d1fc7](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/08d1fc74a081ef5143dbb513095b1249acf8cced))
* add composed rollback column family and codec ([e4c6f4a](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/e4c6f4a92ea18bd8c09d11153a4fdda4ad8df110))
* add wget to Docker image for health checks ([891130d](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/891130d12dc2c2eeb762d0d4471f7d6966c2232d)), closes [#140](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/140)
* **api:** regenerate swagger.json (drop stray dev-shell line) ([1b91a1f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/1b91a1f66b26cb868fa1685442fdba56d084d972))
* apply fourmolu formatting ([8fafcf3](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/8fafcf3ee6f40896830a677a84e4f7deed53a4c7))
* bump haskell-mts and remove stripProofPrefix workaround ([17b6158](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/17b61580f5dc91d5175acccf934d4ad3919165ba))
* bypass forwardTip in KVOnly and resume from cage checkpoint ([3788ce8](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/3788ce8a928053e87a80e922092f8424074a1a12))
* **cage-tx:** realistic reject ex-unit budget (fixes fee over-estimation) ([db4324e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/db4324e61abc0b97e0435fd26876f29364ab6494))
* **cage:** derive eval epoch info from era history ([2cabefc](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/2cabefc7be1110344979684b09746523064116ba))
* **cage:** make pure paths total ([09ea60c](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/09ea60cc26f6fbc1a90c16dab792f80f237b94e9)), closes [#334](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/334)
* **cage:** right-size request feeBuffer from chain-derived envelope ([c42e7bb](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/c42e7bb38584f7c945dda15423e1a14355f527ac))
* cancel async threads before DB close ([a93c139](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a93c139eab65b1386fc35fed9cfd9d17fb750e6b))
* **client:** budget boot cage minting redeemer ([19adc24](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/19adc249e87b1d28b9ebf96124572c186c3716ed))
* **client:** cap end redeemer budgets ([8e37928](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/8e37928bbd8fb5398daaec4c3686ec3606c35014))
* **client:** decode encoded inline datums ([915e177](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/915e177634b52f64338e73541bef49c9fbf756ac))
* **client:** suffix-match the CSMT key binding ([b09f0af](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/b09f0af584c16115fb278c8c04556c564de01761))
* delete proof ordering and API value parameter ([7731b62](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/7731b62c797b452e3bcef03f43e7e03a49b2330b))
* **deps:** bump haskell-mts to completeness inclusion-step-order fix ([a9ca484](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a9ca484bcc46b2b0af57e25d2a3518f73536b5bd)), closes [#319](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/319)
* **e2e:** drop flipTrieRoot forgery — devnet trie_read may be empty ([58dd7f1](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/58dd7f1505a49c5b62d558e1db56e374c9dfc7c5))
* **e2e:** unwrap typed indexer read failures ([99cf2a2](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/99cf2a29b4e6ed8a0965bfba2f1b16f6fcb87506)), closes [#324](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/324) [#332](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/332)
* enable multi-core RTS for all executables ([2b6dc64](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/2b6dc64b861bd8106d05c5408416eacaf8dc6ffe))
* ensure update refund outputs meet minUTxO ([35e8770](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/35e8770db1e2e56210c54c9f5cc909c8a7881a4d))
* error on script eval failure instead of silent fallback ([f7a390c](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f7a390c00637b3091d2f181a2a7986f5994d2d89))
* expose both JSON and Prometheus metrics endpoints ([f15241c](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f15241c8842b6538a9d7b73246b5660d6812fb0a))
* extend the MPFStandalone*Col schema with a dedicated raw-value column (analogous to TrieRawValues on the unified path). `persistentInsert`/`persistentDelete` write/clear the raw column inside the same `runTransactionUnguarded` transaction as the trie mutation (INV-1 write atomicity on the standalone schema). `persistentLookup` reads the raw column instead of delegating to the speculative fallback; no `Just (hashBS k)` survives on the endpoint path. The regression unit test in `HTTP/TrieSpec.hs` exercises the typed client verifier `verifyFactPresentFacts` against the persistent fact endpoint — the same verifier that failed on CI run 26400824147. This effectively undefers T013-S5 (the speculative-path asymmetry note) by closing it directly. ([a88f7a5](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/a88f7a5e772628d84ec671e3214ba64b564d40a1))
* format cabal file, remove unused pragmas, add sha256 pin ([b82e6b5](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/b82e6b501bdb512ff3af37e259f4177fa1c052a4))
* get proofs before delete/update mutations ([99b22e8](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/99b22e8310044a0b189c57488bc62246f7538156))
* give fee division remainder to first refund ([101563a](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/101563aec5f32c33577e1a5f3e77030278e9d876))
* handle early rollbacks on fresh DB ([43befd7](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/43befd7d8669e3c0577d02413f26a0fe8232a416))
* handle PastHorizon in update validity and clean up debug tracing ([1cf70ad](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/1cf70ad427585cc75ef3249827984e395e3b5d0e))
* **http:** log uncaught Warp exceptions ([3cc0105](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/3cc0105e108397ff69a635cc10179435e7322a7d)), closes [#324](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/324)
* **http:** read snapshot and completeness proof atomically ([8f3329e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/8f3329ed66988c2ef5dc871d7aa51c6ab1bd3d6e))
* **http:** type proof-serving read failures ([d04dcf4](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/d04dcf43e9bc0e41580d42b4e9d7c2df448a13f4)), closes [#324](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/324) [#332](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/332)
* **indexer:** decode address-prefixed utxo leaves ([13621d0](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/13621d0adf73d801e1ce2da57d211ffee10df992))
* **indexer:** keep CSMT synced during restoration ([837768e](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/837768e4fa365b7f3a2e01de9e7713eb23196234))
* initialize UTxO rollback points on fresh DB ([75b81a5](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/75b81a5bb2a5afb9b951ce195d81ce8a70786172))
* make proof-bearing reads atomic ([3e7de92](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/3e7de923a9bd70caaae83dfc3c9d002a9969e6a9))
* parse retract tx_id as raw hash, not CBOR ([#181](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/181)) ([6779730](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/67797301215c5badb76d95b14c4596ad56436e88))
* pin onchain dependency to upstream main ([5c26001](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/5c2600122fdfe45c65944d940254a90927f56f9a))
* provide cardano-node via nix develop and bootstrap exe via PATH ([3aaa4be](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/3aaa4be7afdc74dd1c3fbce6ae276ac569f76a97))
* qualify unit-tests target to avoid cabal ambiguity ([1f85153](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/1f851537761475ad7ab35fc176172e0c3b943c76))
* read tip slot from metrics in /status endpoint ([2601fb1](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/2601fb1eae994c3b038fb2f5a336ca802c693ebb)), closes [#176](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/176) [#178](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/178)
* reconcile CSMT proof replay ([5419141](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/54191416dbe1df0bd79abaa49b9a940eed39f8ef))
* refresh trie IORef caches on cache miss from DB ([89e82c0](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/89e82c0b86f722e404a8ea0120f6c8d445968498))
* remove .claude/commands from git, add to .gitignore ([73e1c1f](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/73e1c1ff7e002176c3b56a29b32a49905b5dd794))
* remove extra blank lines in E2E import groups ([40f8b5b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/40f8b5b1ad5583d3e827bdaad64ab9b4ed5d1785))
* remove minCoinTxOut bump, increase feeBuffer to 1M ([3784968](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/3784968d91b94e46068fc11ab7b372ec0f31a213))
* remove mpfs-bootstrap-genesis from CI workflow ([d7d1aa1](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/d7d1aa11ffb4ff15efd241fe29a6e3b9516d4bb1))
* remove mpfs-bootstrap-genesis from nix packages ([7193f17](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/7193f17dd2e265e2f36bd9312841f8751fb5e7a2))
* remove result-docker from git, add to .gitignore ([081752a](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/081752a104c7f5482c48ebfea0345a1257e0c8ad))
* remove stale cardano-mpfs-cage flake input ([966123d](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/966123d095df28c8bd506748153351c4c2632113))
* **retract:** return client error for non-retractable facts ([43a18e0](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/43a18e0365af5a30220680a1a2cbf1132dd4842f))
* run mpfs-bootstrap-genesis directly instead of via cabal run ([986f37d](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/986f37d2bced94b9ad621fae62d21098ec66a80c))
* run unit tests inside nix develop for MPFS_BLUEPRINT env var ([5e0e4f4](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/5e0e4f43e041da8659ffe2feb53ef3c20216d5ec))
* **server:** flush uncaught exception logs ([f9738f3](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f9738f31038b0979e5c6ad45d9e852c7b24a42f0)), closes [#324](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/324)
* **tx-builder:** replace scoped panics with typed failures ([dda5f46](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/dda5f4619b73e63aca7d467b86c52e7f6532107b)), closes [#333](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/333) [#335](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/335)
* update docs URL from paolino to lambdasistemi ([28036b6](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/28036b638d7842ba8e24df0d3394f30d098e0721))
* update Follower/Intersector type params for bumped utxo-csmt ([fa272d7](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/fa272d72b5e802870d0d4e6ab910fb3f8c98859e))
* update onchain pin to main commit e3214cf ([ca971dc](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/ca971dcaf3bdee1fe90db92644ff9c2f879a3dea))
* update tests to expect 32-byte null root for empty tries ([eebba29](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/eebba295b591522a9e4622a182a07a58b4ef9a0b))
* update trie CF offset in PersistentSpec (drop 4 → drop 3) ([fe3acbd](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/fe3acbddad2162ddf15218fcb4209ea25b583461))
* update trie CF offset in UnifiedSpec (drop 10 → drop 9) ([96c7513](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/96c75133d58fa55a664554ddece84468772ceb40))
* **update:** derive update validTo as an in-horizon slot offset ([#324](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/324)) ([5dd5641](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/5dd5641cd2f9be80e61a7baaaed7ba4d1d7128a4))
* use 32-byte null_hash for empty trie root instead of empty ByteString ([bb45411](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/bb454119fab2b4086b52dabcace6c055e5340fa6))
* use HexKey prefix in IO trie layer to match transactional layer ([f05aaac](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/f05aaacccb158147c0181ac1a0e4435b141f7595))
* use Provider LSQ for slot conversion instead of naive arithmetic ([7d296a8](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/7d296a84ab5588cd535395de1b7063d90083dc45)), closes [#174](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/174)
* use txhash#ix format for retract UTxO reference ([#181](https://github.com/lambdasistemi/cardano-mpfs-offchain/issues/181)) ([6f21ef7](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6f21ef7aece278e70115f3c40ee38dc3e4ecbf31))
* **verify:** drop reversed-step completeness compat shim ([1a2f492](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/1a2f4928687807cc6ed99fe35ddd4b24dec4d707))


### Performance Improvements

* **spa:** compress assets and stream reactor wasm ([6d4afbd](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/6d4afbd1b6741e2150aea43b3e3e485658192f69))
* start in InRestoration on fresh DB ([23af561](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/23af561e5a64ffffb26896fbd813c980af0c6886))


### Reverts

* restore gate.sh after final-head e2e failure ([3a3c147](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/3a3c147a44f31c701cc212bf66d607d85a091507))
* switch CI back to ubuntu-latest to test e2e ([29d2d0b](https://github.com/lambdasistemi/cardano-mpfs-offchain/commit/29d2d0ba12696988e65f7dc10efb785cde2d3314))

## 0.1.0.0

- Initial release extracted from haskell-csmt
- 16-ary Merkle Patricia Forestry implementation
- Blake2b-256 hashing compatible with Aiken on-chain validators
- Insertion (single, batch, chunked, streaming)
- Deletion with branch collapsing
- Inclusion proof generation and verification
- Pure in-memory and RocksDB backends
