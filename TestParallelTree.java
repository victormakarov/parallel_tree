import java.util.Collections;
import java.util.LinkedList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Прототип для параллельной обработки веток мульти-дерева на фиксированном пуле потоков (без очередей).
 * Если свободный поток в наличии, то обрабатывать подветку в нём, иначе в текущем.
 */
public class TestParallelTree {
	private static final int TEST_ELEMENTS_COUNT = 10;
	private static final int MAX_INNER_ELEMENTS = 7;
	private static final int MAX_ELEMENTS_DEPTH = 3;

	private static final Random RANDOM = new Random();
	private static final ExecutorService FIXED_THREADS_EXECUTOR =
			new ThreadPoolExecutor(0, Runtime.getRuntime().availableProcessors(),
					60L, TimeUnit.SECONDS, new SynchronousQueue<>());

	public static void main(String[] args) {
		try {
			List<Element> elements = createTestElements();
			processElements(elements);
		} catch (Exception exc) {
			System.out.println("Fatal error: " + exc);
		} finally {
			try {
				FIXED_THREADS_EXECUTOR.shutdown();
				if (!FIXED_THREADS_EXECUTOR.awaitTermination(10, TimeUnit.SECONDS)) {
					FIXED_THREADS_EXECUTOR.shutdownNow();
				}
			} catch (InterruptedException interrupted) {
				System.out.println("Pool shutdown was interrupted");
			}
		}
	}

	private static String processElements(List<Element> elements) {
		final List<Future<String>> taskResults = new LinkedList<>();
		final List<String> results = new LinkedList<>();

		// processing elements on pool while it has available threads
		elements.forEach(element -> {
			try {
				taskResults.add(FIXED_THREADS_EXECUTOR.submit(() -> processElement(element)));
				return;
			} catch (RejectedExecutionException rejected) {
				System.out.println("Rejected by pool: " + rejected.getMessage());
			}
			// if no more available threads => process in current
			String result = processElement(element);
			results.add(result);
			System.out.println("Processed locally: " + result + ", thread: " + Thread.currentThread().getName());
		});

		// waiting, accepting & merging all tasks results
		taskResults.forEach(task -> {
			try {
				String result = task.get();
				results.add(result);
				System.out.println("Processed in pool: " + result);
			} catch (InterruptedException | ExecutionException e) {
				System.out.println("Processing error: " + e.getMessage());
			}
		});

		//return String.join(", ", results);
		return results.toString();
	}

	private static String processElement(Element element) {
		String result = processFinalElement(element);
		final List<Element> innerElements = element.getElements();
		if (innerElements.isEmpty()) {
			return result;
		}
		String innerResult = processElements(innerElements);
		return "{" + result + ": " + innerResult + "}";
	}

	private static String processFinalElement(Element element) {
		try {
			System.out.println("Processing final element: " + element.getId());
			// Task processing here ...
			Thread.sleep(RANDOM.nextInt(500));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		return element.getId();
	}

	private static class Element {
		private final String id;
		private final List<Element> elements;

		private Element(String id, int depth) {
			this.id = id;
			int elementsToCreate = RANDOM.nextInt(MAX_INNER_ELEMENTS);
			if (depth >= MAX_ELEMENTS_DEPTH || 0 == (elementsToCreate % 2)) {
				this.elements = Collections.emptyList();
			} else {
				this.elements = IntStream.rangeClosed(1, elementsToCreate)
						.mapToObj(i -> new Element(id + "-" + i, depth + 1))
						.collect(Collectors.toList());
			}
		}

		public Element(String id) {
			this(id, 1);
			System.out.println(this);
		}

		public String getId() {
			return id;
		}
		public List<Element> getElements() {
			return elements;
		}

		@Override
		public String toString() {
			if (elements.isEmpty()) {
				return id;
			}
			return "{" + id + ": " + elements + "}";
		}
	}

	private static List<Element> createTestElements() {
		return IntStream.rangeClosed(1, TEST_ELEMENTS_COUNT)
				.mapToObj(i -> new Element(String.valueOf(i)))
				.collect(Collectors.toList());
	}
}