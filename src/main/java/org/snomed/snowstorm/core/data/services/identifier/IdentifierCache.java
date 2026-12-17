package org.snomed.snowstorm.core.data.services.identifier;

import java.util.Deque;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;

public class IdentifierCache {
	
	static final int DEFAULT_RECENTLY_ISSUED_WINDOW = 10_000;
	static final long DEFAULT_RECENTLY_ISSUED_MAX_AGE_MILLIS = 24L * 60 * 60 * 1000; // 24 hours

	private final int namespaceId;
	private final String partitionId;
	private final int maxCapacity;
	private final int recentlyIssuedWindow;
	private final long recentlyIssuedMaxAgeMillis;
	private boolean topUpInProgress = false;
	private boolean isLocked = false;
	
	private Deque<Long> identifiers = new ConcurrentLinkedDeque<>();
	private final Set<Long> identifiersPending = ConcurrentHashMap.newKeySet();
	private final Deque<IssuedId> recentlyIssued = new ConcurrentLinkedDeque<>();

	private record IssuedId(long id, long issuedAtMillis) {
	}
	
	IdentifierCache(int namespaceId, String partitionId, int maxCapacity) {
		this(namespaceId, partitionId, maxCapacity, DEFAULT_RECENTLY_ISSUED_WINDOW, DEFAULT_RECENTLY_ISSUED_MAX_AGE_MILLIS);
	}

	IdentifierCache(int namespaceId, String partitionId, int maxCapacity, int recentlyIssuedWindow, long recentlyIssuedMaxAgeMillis) {
		this.namespaceId = namespaceId;
		this.partitionId = partitionId;
		this.maxCapacity = maxCapacity;
		this.recentlyIssuedWindow = recentlyIssuedWindow;
		this.recentlyIssuedMaxAgeMillis = recentlyIssuedMaxAgeMillis;
	}
	
	public int getNamespaceId() {
		return namespaceId;
	}
	public String getPartitionId() {
		return partitionId;
	}
	public int getMaxCapacity() {
		return maxCapacity;
	}
	
	public int identifiersAvailable() {
		return identifiers.size();
	}
	
	Long getIdentifier() {
		Long id = identifiers.pop();
		recentlyIssued.add(new IssuedId(id, System.currentTimeMillis()));
		evictExpiredIssuedIds(); // 'lazy' eviction
		return id;
	}

	/**
	 * Drops issued ids past the configured cutoff, but only once the list has grown past {@code recentlyIssuedWindow}.
	 */
	void evictExpiredIssuedIds() {
		if (recentlyIssued.size() <= recentlyIssuedWindow) {
			return;
		}
		long cutoff = System.currentTimeMillis() - recentlyIssuedMaxAgeMillis;
		IssuedId oldest;
		while ((oldest = recentlyIssued.peek()) != null && oldest.issuedAtMillis() <= cutoff) {
			IssuedId expired = recentlyIssued.poll();
			if (expired != null) {
				identifiersPending.remove(expired.id());
			}
		}
	}

	public boolean isTopUpInProgress() {
		return topUpInProgress;
	}

	public synchronized void setTopUpInProgress(boolean topUpInProgress) {
		this.topUpInProgress = topUpInProgress;
	}

	public void topUp(List<Long> newIdentifiers) {
		for (Long newIdentifier : newIdentifiers) {
			// atomic operation, returns false if already present
			if (identifiersPending.add(newIdentifier)) {
				identifiers.add(newIdentifier);
			}
		}
	}

	public boolean lock() {
		if (isLocked) {
			return false;
		} 
		isLocked = true;
		return true;
	}
	
	public void unlock() {
		isLocked = false;
	}
	
	@Override
	public String toString() {
		return "IdCache(" + namespaceId + " - " + partitionId + ")";
	}

}
