//! Three finite control correlation classes. Completion order is independent
//! from submission order; a later receipt never settles an earlier request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    Ordinary,
    Stop,
    Progress,
}
impl Class {
    fn index(self) -> usize {
        match self {
            Self::Ordinary => 0,
            Self::Stop => 1,
            Self::Progress => 2,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Flight<T> {
    pub request: u64,
    pub context: [u8; 48],
    pub value: T,
}
pub struct Flights<T> {
    entries: [Option<Flight<T>>; 3],
}
impl<T> Default for Flights<T> {
    fn default() -> Self {
        Self {
            entries: [None, None, None],
        }
    }
}
impl<T> Flights<T> {
    pub fn available(&self, class: Class) -> bool {
        self.entries[class.index()].is_none()
    }
    pub fn insert(&mut self, class: Class, flight: Flight<T>) -> Result<(), Flight<T>> {
        if flight.request == 0
            || !self.available(class)
            || self
                .entries
                .iter()
                .flatten()
                .any(|f| f.request == flight.request)
        {
            return Err(flight);
        }
        self.entries[class.index()] = Some(flight);
        Ok(())
    }
    pub fn get(&self, request: u64, context: &[u8; 48]) -> Option<&Flight<T>> {
        self.entries
            .iter()
            .flatten()
            .find(|f| f.request == request && &f.context == context)
    }
    pub fn complete(&mut self, request: u64, context: &[u8; 48]) -> Option<Flight<T>> {
        let index = self.entries.iter().position(|f| {
            f.as_ref()
                .is_some_and(|f| f.request == request && &f.context == context)
        })?;
        self.entries[index].take()
    }
    pub fn iter(&self) -> impl Iterator<Item = &Flight<T>> {
        self.entries.iter().flatten()
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn progress_and_stop_can_overtake_pending_start_without_consuming_it() {
        let mut flights = Flights::default();
        for (class, request) in [(Class::Ordinary, 1), (Class::Stop, 2), (Class::Progress, 3)] {
            assert!(
                flights
                    .insert(
                        class,
                        Flight {
                            request,
                            context: [request as u8; 48],
                            value: request
                        }
                    )
                    .is_ok()
            );
        }
        assert_eq!(flights.complete(3, &[3; 48]).unwrap().value, 3);
        assert_eq!(flights.complete(2, &[2; 48]).unwrap().value, 2);
        assert!(flights.get(1, &[1; 48]).is_some());
        assert!(flights.complete(1, &[2; 48]).is_none());
        assert!(!flights.available(Class::Ordinary));
    }
}
