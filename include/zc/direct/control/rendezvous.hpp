// The interface through which new subscriber incarnations reach a publisher.
//
// A rendezvous owns the objects of a subscriber incarnation until the publisher lets go of them, and attaches
// them to a free slot (Publisher::attach). LocalDomain does it for threads of one process, TopicServer for
// subscriber processes.
#pragma once

namespace zc::direct {

template <class Cfg> class Publisher;

// Where new subscriber incarnations come from (in-process domain, socket
// server, ...). The publisher calls it from its own thread.
template <class Cfg> class Rendezvous {
public:
  virtual ~Rendezvous()                         = default;
  virtual bool pending() const                  = 0; // cheap: checked on every collect()
  virtual void serve(Publisher<Cfg> &publisher) = 0;

protected:
  Rendezvous()                              = default;
  Rendezvous(const Rendezvous &)            = default;
  Rendezvous &operator=(const Rendezvous &) = default;
};

} // namespace zc::direct
