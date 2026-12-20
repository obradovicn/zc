// zc::direct: publish/subscribe without a hub. The publisher owns the buffers,
// subscribers read them in place, and no party can write anything another
// party trusts unchecked. See https://obradovicn.github.io/zec_docs/zc_direct.html.
//
// The sources are split into units; a unit includes only the ones above it:
//   common/         attributes, hashing, the misuse policy, IntrusiveList
//   posix/          memfd, futex, pages, unix-socket helpers
//   config/         the Config contract, Traits, topic naming rules
//   memory/         the shared objects (Layout), their words, Arena
//   control/        Membership, Subscription, states, Rendezvous, ProofOfDeath
//   communication/  Publisher, Subscriber, rings, BufferLedger, ChannelTx
//   rendezvous/     LocalDomain (threads); TopicServer / TopicClient (processes)
//   typed/          TypedPublisher / TypedSubscriber for IDL topics
//
// This header covers threads and typed topics. For processes also include
// rendezvous/topic_server.hpp (publisher) and rendezvous/topic_client.hpp.
#pragma once

#include "zc/direct/communication/publisher.hpp"
#include "zc/direct/communication/subscriber.hpp"
#include "zc/direct/config/config.hpp"
#include "zc/direct/config/topic_name.hpp"
#include "zc/direct/config/traits.hpp"
#include "zc/direct/memory/arena.hpp"
#include "zc/direct/memory/layout.hpp"
#include "zc/direct/rendezvous/local_domain.hpp"
#include "zc/direct/typed/typed.hpp"
