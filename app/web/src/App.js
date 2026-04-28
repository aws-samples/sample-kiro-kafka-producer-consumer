// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: MIT-0

import React, { useState } from 'react';
import { AppLayout, TopNavigation, Container, Header, SpaceBetween, Box, ColumnLayout, Badge, Input, Button, Flashbar } from '@cloudscape-design/components';

function App() {
  const [message, setMessage] = useState('');
  const [notifications, setNotifications] = useState([]);
  const [loading, setLoading] = useState(false);

  const sendMessage = async () => {
    if (!message.trim()) return;
    
    setLoading(true);
    try {
      const response = await fetch('/api/send', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ message: message.trim() })
      });
      
      if (response.ok) {
        setNotifications([{ type: 'success', content: 'Message sent successfully', dismissible: true, id: Date.now().toString() }]);
        setMessage('');
      } else {
        setNotifications([{ type: 'error', content: 'Failed to send message', dismissible: true, id: Date.now().toString() }]);
      }
    } catch (error) {
      setNotifications([{ type: 'error', content: 'Error: ' + error.message, dismissible: true, id: Date.now().toString() }]);
    }
    setLoading(false);
  };

  return (
    <>
      <TopNavigation
        identity={{ href: "#", title: "MSK Dashboard" }}
        utilities={[
          { type: "button", text: "Documentation", href: "#" }
        ]}
      />
      <AppLayout
        navigationHide
        toolsHide
        notifications={<Flashbar items={notifications} />}
        content={
          <SpaceBetween size="l">
            <Container header={<Header variant="h2">MSK Cluster Status</Header>}>
              <ColumnLayout columns={3} variant="text-grid">
                <div>
                  <Box variant="awsui-key-label">Cluster Name</Box>
                  <div>msk-eks-poc</div>
                </div>
                <div>
                  <Box variant="awsui-key-label">Status</Box>
                  <Badge color="green">Active</Badge>
                </div>
                <div>
                  <Box variant="awsui-key-label">Brokers</Box>
                  <div>2</div>
                </div>
              </ColumnLayout>
            </Container>

            <Container header={<Header variant="h2">Send Message to Kafka</Header>}>
              <SpaceBetween size="m">
                <Input
                  value={message}
                  onChange={({ detail }) => setMessage(detail.value)}
                  placeholder="Enter your message"
                  onKeyDown={(e) => e.detail.key === 'Enter' && sendMessage()}
                />
                <Button variant="primary" onClick={sendMessage} loading={loading}>
                  Send Message
                </Button>
              </SpaceBetween>
            </Container>
          </SpaceBetween>
        }
      />
    </>
  );
}

export default App;
