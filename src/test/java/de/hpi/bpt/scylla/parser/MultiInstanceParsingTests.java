package de.hpi.bpt.scylla.parser;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;

import org.jdom2.Document;
import org.jdom2.Element;
import org.jdom2.input.SAXBuilder;
import org.junit.jupiter.api.Test;

import de.hpi.bpt.scylla.model.process.ProcessModel;
import de.hpi.bpt.scylla.model.process.node.MultiInstanceInfo;
import de.hpi.bpt.scylla.exception.ScyllaValidationException;

/**
 * Verifies that {@code bpmn:multiInstanceLoopCharacteristics} is parsed for the federated-learning sample
 * (sequential sub-process round loop, cardinality 10; parallel client task, cardinality 48), without running
 * any simulation.
 */
public class MultiInstanceParsingTests {

    private ProcessModel parse(File bpmnFile) throws Exception {
        SAXBuilder saxBuilder = new SAXBuilder();
        Document document = saxBuilder.build(bpmnFile);
        Element rootElement = document.getRootElement();
        ProcessModelParser parser = new ProcessModelParser(null);
        return parser.parse(rootElement);
    }

    @Test
    public void federatedLearningRoundLoopIsSequentialWithCardinality10() throws Exception {
        ProcessModel processModel = parse(new File("samples/federated_learning/federated_learning.bpmn"));

        Integer roundLoopNodeId = processModel.getIdentifiersToNodeIds().get("round_loop");
        assertEquals(1, new java.util.HashSet<>(processModel.getSubProcesses().keySet()).size());
        MultiInstanceInfo roundLoopInfo = processModel.getMultiInstanceActivities().get(roundLoopNodeId);
        assertEquals(10, roundLoopInfo.getLoopCardinality());
        assertTrue(roundLoopInfo.isSequential());
    }

    @Test
    public void federatedLearningClientRoundIsParallelWithCardinality48() throws Exception {
        ProcessModel processModel = parse(new File("samples/federated_learning/federated_learning.bpmn"));

        Integer roundLoopNodeId = processModel.getIdentifiersToNodeIds().get("round_loop");
        ProcessModel roundLoopModel = processModel.getSubProcesses().get(roundLoopNodeId);
        Integer clientRoundNodeId = roundLoopModel.getIdentifiersToNodeIds().get("client_round");
        MultiInstanceInfo clientRoundInfo = roundLoopModel.getMultiInstanceActivities().get(clientRoundNodeId);
        assertEquals(48, clientRoundInfo.getLoopCardinality());
        assertFalse(clientRoundInfo.isSequential());
    }

    @Test
    public void serverRoundHasNoMultiInstanceInfo() throws Exception {
        ProcessModel processModel = parse(new File("samples/federated_learning/federated_learning.bpmn"));

        Integer roundLoopNodeId = processModel.getIdentifiersToNodeIds().get("round_loop");
        ProcessModel roundLoopModel = processModel.getSubProcesses().get(roundLoopNodeId);
        Integer serverRoundNodeId = roundLoopModel.getIdentifiersToNodeIds().get("server_round");
        assertFalse(roundLoopModel.getMultiInstanceActivities().containsKey(serverRoundNodeId));
    }

    @Test
    public void rejectsInvalidCardinalityAndSequentialFlag() throws Exception {
        Document document = new SAXBuilder().build(new File("samples/federated_learning/federated_learning.bpmn"));
        Element root = document.getRootElement();
        org.jdom2.Namespace ns = root.getNamespace();
        Element loop = root.getChild("process", ns).getChild("subProcess", ns)
                .getChild("multiInstanceLoopCharacteristics", ns);
        Element cardinality = loop.getChild("loopCardinality", ns);
        cardinality.setText("0");
        assertThrows(ScyllaValidationException.class, () -> new ProcessModelParser(null).parse(root));
        cardinality.setText("10");
        loop.setAttribute("isSequential", "invalid");
        assertThrows(ScyllaValidationException.class, () -> new ProcessModelParser(null).parse(root));
    }
}
